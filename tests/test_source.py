import json
from dataclasses import replace
from math import ceil
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
import requests
from dlt.destinations.impl.filesystem.filesystem import FilesystemClient
from fakes import NEW, OLD, FakeShopify, Store

import dlt_shopify
import dlt_shopify.bulk
from dlt_shopify import (
    ENTITIES,
    Change,
    Changes,
    Child,
    MissingScopeError,
    ShopifyError,
    ShopUnavailableError,
    ThrottledError,
    find_changes,
    shopify_source,
)
from dlt_shopify.bulk import ShopifyClient


@pytest.fixture
def shopify(monkeypatch: pytest.MonkeyPatch) -> FakeShopify:
    fake = FakeShopify()
    monkeypatch.setattr(ShopifyClient, "graphql", lambda self, query, variables=None: fake.graphql(query, variables))
    monkeypatch.setattr(ShopifyClient, "stream_jsonl", lambda self, url, offset=0: fake.stream_jsonl(url, offset))
    # One product sits in two collections: child ids repeat, so only (parent_id, id) is unique.
    fake.collection("sale", ["hat", "sock"], OLD)
    fake.collection("new", ["hat"], OLD)
    fake.collection("gone", ["scarf"], OLD)
    return fake


@pytest.fixture
def store(tmp_path: Path) -> Store:
    return Store(tmp_path)


@pytest.mark.parametrize("fits_on_page", [True, False])
def test_sync_follows_every_kind_of_change(shopify: FakeShopify, store: Store, fits_on_page: bool) -> None:
    shopify.fits_on_page = fits_on_page
    changes = store.sync()
    assert (list(changes.pages), list(changes.jobs)) == (
        (["collections"], []) if fits_on_page else ([], ["collections"])
    )
    assert store.members() == [("gone", "scarf"), ("new", "hat"), ("sale", "hat"), ("sale", "sock")]
    assert store.rows("collections", "id") == [("gone",), ("new",), ("sale",)]

    shopify.collection("sale", ["hat", "glove"], NEW)  # one member swapped
    store.sync()
    assert store.members() == [("gone", "scarf"), ("new", "hat"), ("sale", "glove"), ("sale", "hat")]

    shopify.collection("sale", [], "2026-03-01T00:00:00Z")  # the last members removed
    store.sync()
    assert store.members() == [("gone", "scarf"), ("new", "hat")]

    shopify.delete_collection("gone")  # deleted, with nothing else changed
    store.sync()
    assert store.members() == [("new", "hat")]
    assert store.rows("collections", "id") == [("new",), ("sale",)]


@pytest.mark.parametrize("same_machine", [True, False])
def test_killed_load_carries_on_from_its_last_save(
    shopify: FakeShopify, store: Store, monkeypatch: pytest.MonkeyPatch, same_machine: bool
) -> None:
    store.sync()
    shopify.fits_on_page = False
    shopify.collection("sale", ["hat", "glove", "belt"], NEW)
    shopify.collection("new", ["sock"], NEW)
    shopify.delete_collection("gone")
    monkeypatch.setattr(dlt_shopify, "PART_BYTES", 2)  # The fake's offsets count lines.
    collections = {"collections": ENTITIES["collections"]}
    jobs = find_changes(store.pipeline(), "test", "x", collections).jobs
    assert store.load(store.pipeline(), jobs, parts=1) == 1

    # Killed after the second part's rows are written, but before its progress is.
    killed = store.pipeline()
    with monkeypatch.context() as patch:
        patch.setattr(FilesystemClient, "complete_load", lambda self, load_id: 1 / 0)
        with pytest.raises(Exception, match="division by zero"):
            store.load(killed, jobs)
    # Nothing is deleted yet, and the next sync would still find the same changes.
    assert {("gone", "scarf"), ("new", "hat"), ("sale", "sock")} <= set(store.members())
    assert (
        find_changes(store.pipeline(), "test", "x", collections).jobs["collections"]["cursor"]
        == (jobs["collections"]["cursor"])
    )

    shopify.lines_read = 0
    assert store.load(killed if same_machine else store.pipeline(), jobs) == 5
    assert shopify.lines_read == 10 + 4  # 10 were left, and each part but the last reads one line ahead.
    assert store.members() == [("new", "sock"), ("sale", "belt"), ("sale", "glove"), ("sale", "hat")]
    assert store.rows("collections", "id") == [("new",), ("sale",)]
    assert store.load(store.pipeline(), jobs) == 0  # A retry after the end has nothing to do.


@pytest.mark.parametrize("part_lines", [2, 4])
def test_killed_first_sync_stores_every_row_once(
    shopify: FakeShopify, store: Store, monkeypatch: pytest.MonkeyPatch, part_lines: int
) -> None:
    shopify.fits_on_page = False
    monkeypatch.setattr(dlt_shopify, "PART_BYTES", part_lines)
    # dlt stores this child's table in snake case.
    entities = {"collections": replace(ENTITIES["collections"], child=Child("memberProducts", "id"))}
    jobs = find_changes(store.pipeline(), "test", "x", entities).jobs
    # Every part is killed once with its rows written but not its progress, then retried on a new machine.
    for _ in range(ceil(14 / part_lines)):
        with monkeypatch.context() as patch:
            patch.setattr(FilesystemClient, "complete_load", lambda self, load_id: 1 / 0)
            with pytest.raises(Exception, match="division by zero"):
                store.load(store.pipeline(), jobs, entities=entities)
        assert store.load(store.pipeline(), jobs, parts=1, entities=entities) == 1
    assert store.load(store.pipeline(), jobs, entities=entities) == 0
    members = store.rows("collections__member_products", "parent_id", "id")
    assert members == [("gone", "scarf"), ("new", "hat"), ("sale", "hat"), ("sale", "sock")]
    assert store.rows("collections", "id") == [("gone",), ("new",), ("sale",)]


@pytest.mark.parametrize("fits_on_page", [True, False])
def test_source_finds_and_loads_in_one_run(shopify: FakeShopify, store: Store, fits_on_page: bool) -> None:
    shopify.fits_on_page = fits_on_page
    pipeline = store.pipeline()
    pipeline.run(shopify_source("test", "x", {"collections": ENTITIES["collections"]}), table_format="delta")
    assert store.members() == [("gone", "scarf"), ("new", "hat"), ("sale", "hat"), ("sale", "sock")]


def test_entities_wait_for_a_free_slot(shopify: FakeShopify, store: Store) -> None:
    store.sync()
    shopify.fits_on_page = False
    shopify.slots_taken = True
    shopify.collection("sale", ["glove"], NEW)
    shopify.delete_collection("gone")
    assert store.sync() == ({}, {}, ["collections"])

    shopify.slots_taken = False
    assert list(store.sync().jobs) == ["collections"]
    assert store.members() == [("new", "hat"), ("sale", "glove")]


def test_source_waits_for_a_free_slot(shopify: FakeShopify, store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    shopify.fits_on_page = False
    shopify.slots_taken = True
    monkeypatch.setattr("time.sleep", lambda _: setattr(shopify, "slots_taken", False))
    pipeline = store.pipeline()
    pipeline.run(shopify_source("test", "x", {"collections": ENTITIES["collections"]}), table_format="delta")
    assert len(store.members()) == 4


def test_nothing_to_load_when_nothing_changed(shopify: FakeShopify, store: Store) -> None:
    store.sync()
    assert store.sync() == ({}, {}, [])


def test_entity_without_updated_at_loads_only_when_it_differs(shopify: FakeShopify, store: Store) -> None:
    store.sync("publications")
    assert store.sync("publications") == ({}, {}, [])

    shopify.channels = ["pos"]
    store.sync("publications")
    assert store.rows("publications__channels", "id") == [("pos",)]
    assert store.rows("publications", "id", "catalog__id") == [("pub", "cat")]

    shopify.channels = []
    store.sync("publications")
    assert store.rows("publications__channels", "id") == []


def test_entities_and_fields_follow_the_apps_scopes(shopify: FakeShopify, store: Store) -> None:
    shopify.scopes = ["read_orders"]
    assert store.sync() == ({}, {}, [])

    orders = ENTITIES["orders"].for_scopes({"read_orders"})
    assert orders and "customer" not in orders.fields
    orders = ENTITIES["orders"].for_scopes({"read_orders", "read_customers"})
    assert orders and "customer" in orders.fields

    products = ENTITIES["products"].for_scopes({"read_products"})
    assert products and products.child is None
    products = ENTITIES["products"].for_scopes({"read_products", "read_publications"})
    assert products and products.child


def test_an_entity_shopify_wont_fully_read_is_skipped(
    shopify: FakeShopify, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    shopify.scopes.append("read_inventory")
    denied = {"message": "Access denied for name field.", "extensions": {"code": "ACCESS_DENIED"}}

    def graphql(self: ShopifyClient, query: str, variables: dict[str, Any] | None = None) -> Any:
        if query.startswith("{ locations"):
            raise MissingScopeError([denied])
        return shopify.graphql(query, variables)

    monkeypatch.setattr(ShopifyClient, "graphql", graphql)
    changes = store.sync(entities={name: ENTITIES[name] for name in ("collections", "locations")})
    assert list(changes.pages) == ["collections"]


def _reply(status: int, errors: list[dict[str, Any]]) -> requests.Response:
    response = requests.Response()
    response.status_code, response._content = status, json.dumps({"errors": errors}).encode()
    return response


@pytest.mark.parametrize(
    ("reply", "raised"),
    [
        (_reply(200, [{"message": "", "extensions": {"code": "ACCESS_DENIED"}}]), MissingScopeError),
        (_reply(200, [{"message": "", "extensions": {"code": "THROTTLED"}}]), ThrottledError),
        (_reply(200, [{"message": "Field doesn't exist"}]), ShopifyError),
        (_reply(402, []), ShopUnavailableError),
    ],
)
def test_the_client_names_what_went_wrong(
    reply: requests.Response, raised: type[ShopifyError], monkeypatch: pytest.MonkeyPatch
) -> None:
    def post(*args: Any, **kwargs: Any) -> requests.Response:
        reply.raise_for_status()
        return reply

    monkeypatch.setattr(dlt_shopify.bulk, "THROTTLE_RETRIES", 0)
    client = ShopifyClient("test", "x")
    monkeypatch.setattr(client.client, "post", post)
    with pytest.raises(raised) as error:
        client.graphql("{ shop { id } }")
    assert type(error.value) is raised


def test_fields_can_be_added_to_an_entity() -> None:
    products = replace(ENTITIES["products"], fields=ENTITIES["products"].fields + " templateSuffix")
    assert "templateSuffix" in products.bulk_query(None)


def test_first_sync_can_start_from_a_date(shopify: FakeShopify, store: Store) -> None:
    shopify.collection("sale", ["hat"], NEW)
    recent = {"collections": replace(ENTITIES["collections"], start="2026-01-15T00:00:00Z")}
    store.sync(entities=recent)
    assert store.rows("collections", "id") == [("sale",)]

    # Moving the start, as a window of days does, doesn't start the sync again.
    shopify.collection("new", ["sock"], "2026-03-01T00:00:00Z")
    store.sync(entities={"collections": replace(recent["collections"], start="2026-02-15T00:00:00Z")})
    assert store.rows("collections", "id") == [("new",), ("sale",)]


def test_entities_that_cannot_be_filtered_cannot_be_limited() -> None:
    with pytest.raises(ValueError, match="locations can't be limited"):
        replace(ENTITIES["locations"], only=frozenset({"1"}))


def test_rows_without_an_id_take_it_from_their_key(store: Store) -> None:
    row = {"id": "hat", "title": "2026-01-01T00:00:00Z", "updatedAt": NEW}
    channel = {"publication": {"id": "web"}, "__parentId": "hat"}
    change: Change = {
        "rows": [row, channel],
        "deleted": [],
        "checked_at": "2026-02-02T00:00:00+00:00",
        "cursor": None,
        "shape": "",
        "only": [],
    }
    store.load(store.pipeline(), {"products": change})
    assert store.rows("products__resource_publications_v2", "parent_id", "id") == [("hat", "web")]
    assert store.rows("products", "title") == [("2026-01-01T00:00:00Z",)]  # text, though it looks like a time


def test_flat_files_follow_the_tables(shopify: FakeShopify, store: Store, monkeypatch: pytest.MonkeyPatch) -> None:
    queries = {
        "collections": "FROM collections",
        "members": "SELECT parent_id, id FROM collections__products",
        "channels": "FROM publications__channels",  # not synced, so there is no table to read
    }

    def in_step() -> bool:
        return (
            store.flat("collections", "id") == store.rows("collections", "id")
            and store.flat("members", "parent_id", "id") == store.members()
        )

    changes = store.sync().pages
    assert store.write_flat(changes, queries) == ["collections", "members"]

    # Expected columns and tables read as null or empty until they exist.
    expected = {"collections": {"image__url": "VARCHAR"}, "missing": {"id": "VARCHAR"}}
    padded = {"padded": "SELECT id, image__url, (SELECT count(*) FROM missing) AS missing FROM collections"}
    assert store.write_flat(changes, padded, expected) == ["padded"]
    assert store.flat("padded", "id", "image__url", "missing")[0] == ("gone", None, 0)
    # Without its id, a table that doesn't exist yet can't be taken for an empty one.
    late = {
        "late": "SELECT id, (SELECT count(*) FROM publications WHERE id = collections.id) AS found FROM collections"
    }
    assert store.write_flat(changes, late, {"publications": {"name": "VARCHAR"}}) == []
    assert store.write_flat({}, queries) == []
    assert in_step() and len(store.flat("collections", "id")) == 3
    schema = store.flat_table("collections").schema
    assert schema.names == ["id", "updated_at"]
    assert str(schema.field("updated_at").type) == "timestamp[us]"  # no timezone, for Athena

    # A write that fails partway leaves the last file alone.
    for name in ("sale", "new"):
        shopify.collection(name, [], NEW)
    shopify.delete_collection("gone")
    shopify.fits_on_page = False
    changes = store.sync().jobs
    before = store.flat("collections", "id")
    with monkeypatch.context() as patch:
        patch.setattr(pq.ParquetWriter, "write_batch", lambda *_: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            store.write_flat(changes, queries)
    assert store.flat("collections", "id") == before

    # The retry finds everything loaded already, and still brings the files up to date. One is now empty.
    assert store.load(store.pipeline(), changes) == 0
    store.write_flat(changes, queries)
    assert in_step() and store.flat("members", "id") == []


@pytest.mark.parametrize("fits_on_page", [True, False])
def test_products_are_fetched_only_for_named_collections(
    shopify: FakeShopify, store: Store, fits_on_page: bool
) -> None:
    shopify.fits_on_page = fits_on_page
    shopify.collection("sale", ["sock", "hat", "belt"], OLD)

    def sync(*names: str) -> Changes:
        products = replace(
            ENTITIES["collections"],
            name="collectionProducts",
            connection="collections",
            fields="id updatedAt",
            only=frozenset(names),
        )
        return store.sync(entities={"collectionProducts": products})

    def members() -> dict[str, list[str]]:
        found: dict[str, list[str]] = {}
        for parent, _, member in store.rows("collection_products__products", "parent_id", "position", "id"):
            found.setdefault(parent, []).append(member)
        return found

    assert sync() == ({}, {}, [])
    sync("sale")
    assert members() == {"sale": ["sock", "hat", "belt"]}

    # One that is newly named is fetched though it hasn't changed. One that isn't named is left alone when it has.
    shopify.collection("sale", ["belt", "sock", "hat"], NEW)
    shopify.collection("gone", ["hat"], NEW)
    sync("sale", "new")
    assert members() == {"sale": ["belt", "sock", "hat"], "new": ["hat"]}
    if fits_on_page:
        assert sync("sale", "new") == ({}, {}, [])

    sync("new")
    assert members() == {"new": ["hat"]}
    assert store.rows("collection_products", "id") == [("new",)]
    sync()
    assert members() == {}
    assert sync() == ({}, {}, [])


def test_a_changed_query_syncs_everything_again(shopify: FakeShopify, store: Store) -> None:
    store.sync()
    assert store.sync() == ({}, {}, [])
    collections = ENTITIES["collections"]
    more = {"collections": replace(collections, fields=collections.fields + " templateSuffix")}
    assert len(store.sync(entities=more).pages["collections"]["rows"]) == 3 + 4
    assert store.sync(entities=more) == ({}, {}, [])


@pytest.mark.parametrize("fits_on_page", [True, False])
def test_rows_shopify_no_longer_returns_survive_a_changed_query(
    shopify: FakeShopify, store: Store, fits_on_page: bool
) -> None:
    shopify.fits_on_page = fits_on_page
    collections = replace(ENTITIES["collections"], keep_unreturned=True)
    store.sync(entities={"collections": collections})

    # Shopify says when a record is deleted, but not when it's too old for the app to read.
    del shopify.members["gone"], shopify.updated_at["gone"]
    shopify.delete_collection("new")
    shopify.collection("sale", ["sock"], NEW)
    shopify.fields = {"handle": "h"}
    changed = replace(collections, fields=collections.fields + " templateSuffix")
    store.sync(entities={"collections": changed})
    assert store.rows("collections", "id", "handle") == [("gone", None), ("sale", "h")]
    assert store.members() == [("gone", "scarf"), ("sale", "sock")]

    # It has caught up, so the next sync has nothing to do.
    shopify.fits_on_page = True
    shopify.deleted = []
    assert store.sync(entities={"collections": changed}) == ({}, {}, [])


def test_orders_are_kept_because_shopify_stops_returning_old_ones() -> None:
    assert ENTITIES["orders"].keep_unreturned
