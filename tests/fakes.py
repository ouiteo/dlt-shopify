"""Stands in for Shopify, and a lake to sync it into."""

import re
from collections.abc import Iterator, Mapping
from itertools import islice
from pathlib import Path
from typing import Any

import dlt
import pyarrow.parquet as pq

from dlt_shopify import ENTITIES, Change, Changes, Entity, find_changes, load_changes
from dlt_shopify.bulk import GET_OPERATION, RUN_QUERY
from dlt_shopify.flat_files import write_flat_files

OLD, NEW = "2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z"


class FakeShopify:
    """Collections and publications held in memory, answered as pages or as a bulk file."""

    def __init__(self) -> None:
        self.fits_on_page = True
        self.scopes = ["write_products", "read_publications"]
        self.updated_at: dict[str, str] = {}
        self.members: dict[str, list[str]] = {}
        self.channels = ["online_store"]
        self.deleted: list[str] = []
        # Fields every collection has.
        self.fields: dict[str, str] = {}
        self.bulk_query = ""
        self.jobs = self.lines_read = 0
        self.slots_taken = False

    def collection(self, name: str, members: list[str], updated_at: str) -> None:
        self.members[name], self.updated_at[name] = members, updated_at

    def delete_collection(self, name: str) -> None:
        del self.members[name], self.updated_at[name]
        self.deleted.append(name)

    def graphql(self, query: str, variables: dict[str, Any] | None = None) -> Any:
        if query == RUN_QUERY:
            assert variables
            if self.slots_taken:
                error = {"code": "OPERATION_IN_PROGRESS", "message": "", "field": None}
                return {"bulkOperationRunQuery": {"bulkOperation": None, "userErrors": [error]}}
            self.bulk_query = variables["query"]
            self.jobs += 1
            return {"bulkOperationRunQuery": {"bulkOperation": {"id": f"job-{self.jobs}"}, "userErrors": []}}
        if query == GET_OPERATION:
            return {"node": {"status": "COMPLETED", "url": "https://bulk"}}
        if "currentAppInstallation" in query:
            events = [{"node": {"subjectId": name, "subjectType": "COLLECTION"}} for name in self.deleted]
            return {
                "currentAppInstallation": {"accessScopes": [{"handle": scope} for scope in self.scopes]},
                "events": {"pageInfo": {"hasNextPage": False}, "edges": events if variables else []},
            }
        if query.startswith("{ publications"):
            channels = [{"node": {"id": name, "name": name}} for name in self.channels]
            nodes = [{"id": "pub", "catalog": {"id": "cat"}, "channels": {"edges": channels}}]
            return {"publications": {"pageInfo": {"hasNextPage": False}, "edges": [{"node": node} for node in nodes]}}
        return {"collections": {"pageInfo": {"hasNextPage": not self.fits_on_page}, "edges": self._collections(query)}}

    def _collections(self, query: str) -> list[dict[str, Any]]:
        # Ids before updated_at are wanted whatever has changed, and those after it only if they have.
        always, _, rest = query.partition("updated_at:>='")
        since = rest.partition("'")[0]
        limited = "id:" in query

        def matches(name: str) -> bool:
            if re.search(rf"id:{name}\b", always):
                return True
            return self.updated_at[name] >= since and (not limited or bool(re.search(rf"id:{name}\b", rest)))

        return [
            {
                "node": {
                    "id": name,
                    "updatedAt": self.updated_at[name],
                    **self.fields,
                    "products": {"edges": [{"node": {"id": member}} for member in members]},
                }
            }
            for name, members in self.members.items()
            if matches(name)
        ]

    def stream_jsonl(self, url: str, offset: int) -> Iterator[tuple[int, dict[str, Any]]]:
        parents: list[dict[str, Any]] = []
        children: list[dict[str, Any]] = []
        for edge in self._collections(self.bulk_query):
            node = edge["node"]
            members = [{**member["node"], "__parentId": node["id"]} for member in node.pop("products")["edges"]]
            children = members + children
            parents.append(node)
        # Real bulk files sometimes repeat a record, and don't keep children next to their parent, but do keep
        # a parent's children in order.
        lines = parents + children + parents + children
        for number, line in enumerate(lines[offset:], offset + 1):
            self.lines_read += 1
            yield number, dict(line)


class Store:
    """Syncs into one lake, each time from a new working directory as on a new Lambda."""

    def __init__(self, path: Path) -> None:
        self.path, self.runs = path, 0

    def pipeline(self) -> dlt.Pipeline:
        self.runs += 1
        return dlt.pipeline(
            pipeline_name="test_shopify",
            destination=dlt.destinations.filesystem(bucket_url=str(self.path / "lake")),
            dataset_name="shop",
            pipelines_dir=str(self.path / f"run-{self.runs}"),
        )

    def sync(self, entity: str = "collections", entities: Mapping[str, Entity] | None = None) -> Changes:
        entities = entities or {entity: ENTITIES[entity]}
        changes = find_changes(self.pipeline(), "test", "x", entities)
        found = {**changes.pages, **changes.jobs}
        # Loading the same changes twice, as a retry would, must make no difference.
        for _ in range(2 if found else 0):
            self.load(self.pipeline(), found, entities=entities)
        return changes

    def load(
        self,
        pipeline: dlt.Pipeline,
        changes: Mapping[str, Change],
        parts: int | None = None,
        entities: Mapping[str, Entity] = ENTITIES,
    ) -> int:
        """Load up to this many parts, returning how many there were."""
        return len(list(islice(load_changes(pipeline, "test", "x", changes, entities), parts)))

    def rows(self, table: str, *columns: str) -> list[tuple[Any, ...]]:
        pipeline = self.pipeline()
        pipeline.sync_destination()
        return sorted(pipeline.dataset()[table].select(*columns).fetchall())

    def write_flat(
        self,
        changes: Mapping[str, Change],
        queries: Mapping[str, str],
        columns: Mapping[str, Mapping[str, str]] | None = None,
    ) -> list[str]:
        url = str(self.path / "flat/{name}/store=test/data.parquet")
        return write_flat_files(self.pipeline(), changes, queries, url, columns)

    def flat_table(self, name: str) -> Any:
        return pq.read_table(self.path / f"flat/{name}/store=test/data.parquet", partitioning=None)

    def flat(self, table: str, *columns: str) -> list[tuple[Any, ...]]:
        file = self.flat_table(table)
        return sorted(zip(*(file[column].to_pylist() for column in columns), strict=True))

    def members(self) -> list[tuple[Any, ...]]:
        return self.rows("collections__products", "parent_id", "id")
