"""dlt source for Shopify: one GraphQL page for small changes, bulk queries for large ones."""

import hashlib
import json
import logging
import time
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping, Set
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple, NotRequired, TypedDict, cast

import dlt
from dlt.common.libs.deltalake import get_delta_tables
from dlt.common.pipeline import LoadInfo
from dlt.common.schema.typing import TCdcStrategyDict, TSimpleRegex
from dlt.sources import DltResource

from dlt_shopify.bulk import ShopifyClient
from dlt_shopify.entities import ENTITIES, NESTED_PAGE_SIZE, Child, Entity
from dlt_shopify.exceptions import (
    BulkOperationError,
    MissingScopeError,
    ShopifyError,
    ShopUnavailableError,
    ThrottledError,
)

__all__ = [
    "ENTITIES",
    "BulkOperationError",
    "MissingScopeError",
    "ShopifyError",
    "ShopUnavailableError",
    "ThrottledError",
    "Change",
    "Changes",
    "Child",
    "Entity",
    "find_changes",
    "load_changes",
    "shopify_source",
]

logger = logging.getLogger(__name__)

SOURCE_NAME = "shopify"
BATCH_SIZE = 5_000
# How much of a bulk file to load before saving: about a minute's work, and so the most a retry repeats.
PART_BYTES = 256_000_000
# Shopify's search index can trail a write, so a cursor never moves closer to the present than this.
INDEX_LAG = timedelta(minutes=5)
SLOT_POLL_SECONDS = 10.0


class Cursor(TypedDict):
    """How far an entity has been synced."""

    # A fingerprint of the whole entity, rather than a time, when it has no updatedAt.
    updated_since: str
    deleted_since: str
    has_children: bool
    # What the entity asked for, so that asking for something else starts again.
    shape: str
    # The ids it was limited to. Empty if it wasn't.
    only: list[str]


class Progress(TypedDict):
    """How much of a bulk file has been loaded. Saved in the same load as the rows it counts."""

    operation_id: str
    # Where the next part starts, or None once the whole file is loaded.
    offset: int | None
    newest: str
    has_children: bool
    synced_parents: list[str]


class Change(TypedDict):
    """What to load for one entity: rows already fetched, or the bulk query that is fetching them.

    Plain JSON. A durable runtime can checkpoint the ones with an operation_id, which carry no rows.
    """

    rows: NotRequired[list[dict[str, Any]]]
    operation_id: NotRequired[str]
    deleted: list[str]
    checked_at: str
    cursor: Cursor | None
    shape: str
    only: list[str]


class Changes(NamedTuple):
    pages: dict[str, Change]
    jobs: dict[str, Change]
    # Entities that need a bulk query when the app has no free slot. Nothing is lost by finding them again later.
    waiting: list[str]


def _timestamp(at: datetime) -> str:
    return at.strftime("%Y-%m-%dT%H:%M:%SZ")


def _fingerprint(rows: Iterable[dict[str, Any]]) -> str:
    lines = sorted(json.dumps(row, sort_keys=True) for row in rows)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def _flatten(entity: Entity, node: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Turn a nested node into the lines a bulk query would return for it."""
    connection = entity.child.connection if entity.child else ""
    children = node[connection]["edges"] if connection else []
    yield {key: value for key, value in node.items() if key != connection}
    for edge in children:
        yield {**edge["node"], "__parentId": node["id"]}


def _columns(row: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    """Spread nested objects over columns, such as product__id. Lists are left to become JSON."""
    columns: dict[str, Any] = {}
    for key, value in row.items():
        if isinstance(value, dict):
            columns |= _columns(value, f"{prefix}{key}__")
        else:
            columns[prefix + key] = value
    return columns


def _fetch_page(
    client: ShopifyClient, entity: Entity, updated_since: str | None, added: Set[str]
) -> list[dict[str, Any]] | None:
    """Rows changed since the cursor, or None when they don't fit on one page."""
    if entity.only is not None and not entity.only:
        return []
    page = client.graphql(entity.page_query(updated_since, added))[entity.root]
    nodes = [edge["node"] for edge in page["edges"]]
    child = entity.child
    if page["pageInfo"]["hasNextPage"] or (
        child and any(len(node[child.connection]["edges"]) >= NESTED_PAGE_SIZE for node in nodes)
    ):
        return None
    rows = [row for node in nodes for row in _flatten(entity, node)]
    if entity.filtered or updated_since is None:
        return rows
    # These connections return every record each time, changed or not.
    if entity.has_updated_at:
        changed = any(row.get("updatedAt", "") >= updated_since for row in rows)
    else:
        changed = _fingerprint(rows) != updated_since
    return rows if changed else []


def _scopes_and_deletions(
    client: ShopifyClient, entities: Iterable[Entity], cursors: Mapping[str, Cursor]
) -> tuple[set[str], dict[str, list[str]]]:
    """The app's scopes, and the ids deleted since each entity's cursor by subject type."""
    wanted = " OR ".join(
        f"(subject_type:{entity.deleted_event} AND created_at:>='{cursors[entity.name]['deleted_since']}')"
        for entity in entities
        if entity.deleted_event and entity.name in cursors
    )
    scopes = "currentAppInstallation { accessScopes { handle } }"
    events = """events(first: 250, after: $after, sortKey: CREATED_AT, query: $query) {
        pageInfo { hasNextPage endCursor } edges { node { ... on BasicEvent { subjectId subjectType } } }
    }"""
    deleted: dict[str, list[str]] = defaultdict(list)
    if not wanted:
        data = client.graphql(f"{{ {scopes} }}")
    else:
        query = f"query changes($query: String!, $after: String) {{ {scopes} {events} }}"
        after = None
        while True:
            data = client.graphql(query, {"query": f"action:destroy AND ({wanted})", "after": after})
            for edge in data["events"]["edges"]:
                deleted[edge["node"]["subjectType"]].append(edge["node"]["subjectId"])
            if not data["events"]["pageInfo"]["hasNextPage"]:
                break
            after = data["events"]["pageInfo"]["endCursor"]
    return {scope["handle"] for scope in data["currentAppInstallation"]["accessScopes"]}, deleted


def _find_changes(client: ShopifyClient, cursors: Mapping[str, Cursor], entities: Mapping[str, Entity]) -> Changes:
    changes = Changes(pages={}, jobs={}, waiting=[])
    checked_at = datetime.now(UTC).isoformat()
    scopes, deletions = _scopes_and_deletions(client, entities.values(), cursors)

    def find(name: str, declared: Entity) -> None:
        entity = declared.for_scopes(scopes)
        if entity is None:
            logger.warning("Skipping %s: the app doesn't have the %s scope", name, declared.scope)
            return
        cursor = cursors.get(name)
        updated_since = cursor["updated_since"] if cursor else entity.start
        if cursor and cursor.get("shape") != entity.shape:
            # Rows that haven't changed would never get a new field, so sync it all again.
            logger.info("Syncing all of %s: its query has changed", name)
            updated_since = entity.start
            if not entity.keep_unreturned:
                # Without a cursor, what comes back replaces the table rather than being merged into it.
                cursor = None
        only = entity.only or frozenset()
        known = set(cursor["only"]) if cursor else set()
        added = only - known
        change: Change = {
            "deleted": [*deletions.get(entity.deleted_event or "", []), *sorted(known - only)],
            "checked_at": checked_at,
            "cursor": cursor,
            "shape": entity.shape,
            "only": sorted(only),
        }
        try:
            rows = _fetch_page(client, entity, updated_since, added)
        except MissingScopeError as error:
            logger.warning("Skipping %s: the app can't read all of it: %s", name, error)
            return
        if rows is None:
            operation_id = client.start_bulk_query(entity.bulk_query(updated_since, added))
            if operation_id is None:
                changes.waiting.append(name)
            else:
                changes.jobs[name] = {**change, "operation_id": operation_id}
        elif rows or change["deleted"]:
            changes.pages[name] = {**change, "rows": rows}

    # Nearly all of this is waiting for Shopify, so ask about every entity at once.
    with ThreadPoolExecutor() as pool:
        list(pool.map(find, entities, entities.values()))
    return changes


def find_changes(
    pipeline: dlt.Pipeline, shop: str, access_token: str, entities: Mapping[str, Entity] = ENTITIES
) -> Changes:
    """Fetch small changes and start bulk queries for large ones, without waiting.

    Load pages straight away with load_changes. Load jobs the same way once Shopify's
    bulk_operations/finish webhook has arrived for them. With neither, there is nothing to load.

    Shopify runs five bulk queries at once for each app on a shop. Any entity that didn't get a slot is in
    waiting: call this again with those once a job has finished, or leave them for the next sync.
    """
    pipeline.sync_destination()
    cursors = pipeline.state.get("sources", {}).get(SOURCE_NAME, {}).get("cursors", {})
    return _find_changes(ShopifyClient(shop, access_token), cursors, entities)


def _next_part(client: ShopifyClient, progress: Progress, part_bytes: int | None) -> Iterator[dict[str, Any]]:
    """Rows from where the last part stopped, moving the offset along with them."""
    start = progress["offset"] or 0
    url = client.wait_for_operation(progress["operation_id"])
    for end, row in client.stream_jsonl(url, start) if url else ():
        if part_bytes and (progress["offset"] or 0) - start >= part_bytes:
            return
        progress["offset"] = end
        yield row
    progress["offset"] = None


def _stored_keys(table: str, *columns: str) -> Iterator[tuple[str, ...]]:
    """The key of every row in a Delta table, reading nothing but those columns."""
    stored_name = dlt.current.source_schema().naming.normalize_tables_path(table)
    delta = get_delta_tables(dlt.current.pipeline(), stored_name, schema_name=SOURCE_NAME)[stored_name]
    for batch in delta.to_pyarrow_dataset().scanner(columns=list(columns)).to_batches():
        yield from zip(*(batch.column(column).to_pylist() for column in columns), strict=True)


def _merge(key: str, change: Change, everything: bool, synced: list[str], progress: Progress) -> TCdcStrategyDict:
    """Upsert what was loaded. The last part also deletes the rows this change should have loaded but didn't.

    Those are the ones last written before the change was found, whose key is among those synced. Bulk files
    don't keep children next to their parent, so no earlier part can tell which children are missing.
    """
    return {
        "disposition": "merge",
        "strategy": "cdc",
        # Drops the placeholder row that _resource adds when there are only deletions to apply.
        "source_filter": "{staging_table}.id <> ''",
        "destination_scope": (
            "{finished} = 1 AND {table}._dlt_load_id < {found_at} "
            f"AND ({{everything}} = 1 OR {{table}}.{key} IN {{synced}})"
        ),
        # dlt calls these once every row has been extracted, so they can change meanwhile.
        "extra_placeholders": {
            "finished": lambda *_: int(progress["offset"] is None),
            # Load ids are timestamps in this same format.
            "found_at": str(datetime.fromisoformat(change["checked_at"]).timestamp()),
            "everything": int(everything),
            "synced": lambda *_: synced,
        },
    }


def _resource(
    client: ShopifyClient, entity: Entity, change: Change, part_bytes: int | None, seen: set[int]
) -> DltResource:
    child = entity.child
    child_table = f"{entity.name}__{child.connection}" if child else ""
    cursor = change["cursor"]
    deleted = set(change["deleted"])
    all_parents = not entity.filtered
    all_children = all_parents and child is not None and not child.filtered

    # dlt can't delete from a Delta table that has nested tables, so lists stay as JSON columns.
    # max_table_nesting stops it flattening objects too, which _columns does instead.
    @dlt.resource(name=entity.name, max_table_nesting=0)
    def read() -> Iterator[Any]:
        # dlt would make a timestamp of any text that looks like one, such as a metafield's value.
        schema = dlt.current.source_schema()
        schema.remove_type_detection("iso_timestamp")
        schema.update_preferred_types({TSimpleRegex("re:_at$"): "timestamp"})
        state = dlt.current.source_state()
        progress: Progress = {
            "operation_id": change.get("operation_id", ""),
            "offset": 0,
            "newest": "",
            "has_children": False,
            "synced_parents": [],
        }
        saved = state.get("progress", {}).get(entity.name)
        if saved and saved["operation_id"] == progress["operation_id"]:
            progress.update(saved)
        resumed = bool(progress["offset"])
        # Parents whose children are all in this change, or are all gone. Only those that could have lost any.
        synced_parents = [*deleted, *progress["synced_parents"]]
        if "operation_id" in change:
            lines: Iterable[dict[str, Any]] = _next_part(client, progress, part_bytes)
        else:
            lines, progress["offset"] = change["rows"], None

        def hints(table: str, key: list[str], everything: bool, synced: list[str], started: bool) -> Any:
            if cursor:
                disposition: Any = _merge(key[0], change, everything, synced, progress)
            else:
                # A merge holds the whole table in memory, which a large first sync can't afford.
                disposition = "append" if started else "replace"
            return dlt.mark.make_hints(table_name=table, primary_key=key, write_disposition=disposition)

        tables = {
            entity.name: hints(entity.name, ["id"], all_parents, list(deleted), resumed),
            child_table: hints(
                child_table, ["parent_id", "id"], all_children, synced_parents, progress["has_children"]
            ),
        }
        if cursor:
            seen.clear()
        elif resumed and not seen:
            # Appending is only safe to repeat if rows that a killed run had already stored are skipped.
            seen.update(map(hash, _stored_keys(entity.name, "id")))
            if progress["has_children"]:
                seen.update(map(hash, _stored_keys(child_table, "parent_id", "id")))

        loaded: set[str] = set()
        batches: dict[str, list[dict[str, Any]]] = defaultdict(list)

        def flush(table: str) -> Any:
            rows, batches[table] = batches[table], []
            loaded.add(table)
            return dlt.mark.with_hints(rows, tables[table], create_table_variant=True)

        # ponytail: only right when an entity without updatedAt fits in one part, as publications always do.
        fingerprinted: list[dict[str, Any]] = []
        for index, line in enumerate(lines):
            parent_id = line.get("__parentId")
            if parent_id and child and child.key:
                line = {**line, "id": line[child.key]["id"]}
                del line[child.key]
            progress["newest"] = max(progress["newest"], line.get("updatedAt") or "")
            progress["has_children"] = progress["has_children"] or parent_id is not None
            # Bulk files occasionally list the same record twice, and Delta would store both.
            # ponytail: about 70 bytes a row for a whole first sync, so 1 GB at 15M rows.
            key = hash((parent_id, line["id"]) if parent_id else (line["id"],))
            if key in seen or line["id"] in deleted or parent_id in deleted:
                continue
            seen.add(key)
            if not entity.has_updated_at:
                fingerprinted.append(line)
            row = _columns(line)
            if parent_id:
                row["parent_id"] = row.pop("__parentId")
                if child and child.ordered:
                    # Where it is in a bulk file, which holds even when a retry starts partway through.
                    row["position"] = progress["offset"] or index
            elif cursor and child and not child.filtered and not all_children:
                # When it's all synced again, only parents changed since the cursor can have lost a child. Listing
                # the rest would take more memory than their rows do.
                if line.get("updatedAt", cursor["updated_since"]) >= cursor["updated_since"]:
                    synced_parents.append(row["id"])
            table = child_table if parent_id else entity.name
            batches[table].append(row)
            if len(batches[table]) >= BATCH_SIZE:
                yield flush(table)
        for table in [table for table, rows in batches.items() if rows]:
            yield flush(table)

        finished = progress["offset"] is None
        if finished:
            has_children = progress["has_children"] or bool(cursor and cursor["has_children"])
            if cursor:
                # A merge needs at least one row to run, and dlt can't load an empty batch into a keyed table
                # from a fresh working directory. source_filter drops these, so they are never stored.
                if entity.name not in loaded and (resumed if all_parents else deleted):
                    batches[entity.name] = [{"id": ""}]
                    yield flush(entity.name)
                if child_table not in loaded and has_children and (synced_parents or all_children):
                    batches[child_table] = [{"parent_id": "", "id": ""}]
                    yield flush(child_table)
            # Moving the cursor any earlier would make the next sync skip the rest of the file.
            state.setdefault("cursors", {})[entity.name] = _next_cursor(
                change, _fingerprint(fingerprinted) if fingerprinted else progress["newest"], has_children
            )
        if "operation_id" in change:
            progress["synced_parents"] = [] if finished else synced_parents
            state.setdefault("progress", {})[entity.name] = dict(progress)

    return cast(DltResource, read)


def _next_cursor(change: Change, newest: str, has_children: bool) -> Cursor:
    previous = change["cursor"]
    settled = _timestamp(datetime.fromisoformat(change["checked_at"]) - INDEX_LAG)
    updated_since = newest or (previous["updated_since"] if previous else settled)
    if newest.endswith("Z"):
        # updated_at filters work in whole seconds, so this skips the newest record but nothing after it.
        after_newest = _timestamp(datetime.fromisoformat(newest) + timedelta(seconds=1))
        updated_since = min(after_newest, settled)
        if previous:
            updated_since = max(updated_since, previous["updated_since"])
    return {
        "updated_since": updated_since,
        "deleted_since": settled,
        "has_children": has_children,
        "shape": change["shape"],
        "only": change["only"],
    }


@dlt.source(name=SOURCE_NAME)
def shopify_source(
    shop: str = dlt.config.value,
    access_token: str = dlt.secrets.value,
    entities: Mapping[str, Entity] = ENTITIES,
    changes: Mapping[str, Change] | None = None,
) -> list[DltResource]:
    """Loads what find_changes found, or finds it here when no changes are passed in.

    Each bulk file is loaded in one go. Use load_changes for stores too large for that, and find_changes
    when the working directory doesn't outlive a run, because this can't see the cursor without it.

    Found here, large entities' bulk queries run side by side on Shopify (up to 5 per app per shop) and
    each resource polls for its own. The cursor is kept by hand rather than with
    dlt.sources.incremental, because it also has to follow deletions and filtered children.
    """
    client = ShopifyClient(shop=shop, access_token=access_token)
    if changes is None:
        cursors = dlt.current.source_state().get("cursors", {})
        pages, jobs, waiting = _find_changes(client, cursors, entities)
        while waiting:
            time.sleep(SLOT_POLL_SECONDS)
            more = _find_changes(client, cursors, {name: entities[name] for name in waiting})
            pages, jobs, waiting = pages | more.pages, jobs | more.jobs, more.waiting
        changes = {**pages, **jobs}
    return [_resource(client, entities[name], change, None, set()) for name, change in changes.items()]


def load_changes(
    pipeline: dlt.Pipeline,
    shop: str,
    access_token: str,
    changes: Mapping[str, Change],
    entities: Mapping[str, Entity] = ENTITIES,
) -> Iterator[LoadInfo]:
    """Load what find_changes found into Delta, saving after each part of a large bulk file.

    Safe to stop between parts or be killed during one. Call it again with the same changes, from any
    machine, and it carries on from the last save without exporting from Shopify again.
    """
    if pipeline.has_pending_data:
        # Left by a run that was killed here. Another machine may have loaded newer rows since.
        pipeline = pipeline.drop()
    jobs = [name for name, change in changes.items() if "operation_id" in change]
    if jobs:
        # To see what is already loaded. Pages have nothing to look up, and running them restores state anyway.
        pipeline.sync_destination()
    client = ShopifyClient(shop, access_token)
    seen: dict[str, set[int]] = defaultdict(set)

    @dlt.source(name=SOURCE_NAME)
    def next_parts() -> list[DltResource]:
        part_bytes = PART_BYTES // max(len(jobs), 1)
        return [_resource(client, entities[name], change, part_bytes, seen[name]) for name, change in remaining.items()]

    remaining = dict(changes)
    while remaining := {name: change for name, change in remaining.items() if not _is_loaded(pipeline, name, change)}:
        yield pipeline.run(next_parts(), table_format="delta")
        remaining = {name: remaining[name] for name in jobs if name in remaining}


def _is_loaded(pipeline: dlt.Pipeline, name: str, change: Change) -> bool:
    progress = pipeline.state.get("sources", {}).get(SOURCE_NAME, {}).get("progress", {}).get(name)
    return bool(progress and progress["operation_id"] == change.get("operation_id") and progress["offset"] is None)
