# dlt-shopify

A [dlt](https://dlthub.com) source for Shopify, built to run often and cheaply across many stores. Small changes come back in one GraphQL page, and anything larger goes through a [bulk operation](https://shopify.dev/docs/api/usage/bulk-operations/queries).

It covers orders, products, variants, collections, publications, and locations with their inventory levels. Adding an entity is one declaration.

```bash
pip install dlt-shopify
```

```python
import dlt
from dlt_shopify import shopify_source

pipeline = dlt.pipeline(
    "shopify_my_shop", destination=dlt.destinations.filesystem("s3://bucket/raw"), dataset_name="my_shop"
)
pipeline.run(shopify_source(shop="my-shop", access_token="shpat_..."), table_format="delta")
```

It needs Admin API 2026-01 or later, and writes [Delta](https://delta.io) tables to any filesystem dlt supports. Other destinations aren't tested.

## What you get

- **Incremental syncs** on `updatedAt`. The cursor is kept in dlt's state next to the data, so nothing local has to survive between runs.
- **Deletes.** Deleted records come from Shopify's events feed, and removed children are worked out when their parent changes. Inventory levels of deleted variants are the exception.
- **Nested results in their own tables,** such as `orders__line_items` and `collections__products`, keyed on `(parent_id, id)`.
- **Only what the app can read.** Entities and fields it has no scope for are skipped.
- **New fields reach old rows.** Change what an entity asks for and it syncs again from the start.
- **Old orders are kept.** Without `read_all_orders`, Shopify only returns the last 60 days. Older orders you've already synced stay when you change the fields, with nulls in the new ones. Set `keep_unreturned` for the same on another entity.

## Choosing what to sync

Entities are frozen dataclasses, so change one with `replace`:

```python
from dataclasses import replace
from dlt_shopify import ENTITIES

products = ENTITIES["products"]
entities = {
    # An extra field
    "products": replace(products, fields=products.fields + " templateSuffix"),
    # A first sync that only goes back so far
    "orders": replace(ENTITIES["orders"], start="2026-01-01T00:00:00Z"),
    # Only these collections
    "collections": replace(ENTITIES["collections"], only=frozenset({"gid://shopify/Collection/123"})),
}
shopify_source(shop="my-shop", access_token="shpat_...", entities=entities)
```

## Running it without waiting

Shopify can take minutes to prepare a bulk file. On Lambda, or anything else billed by the second, split the sync in two:

```python
from dlt_shopify import find_changes, load_changes

pages, jobs, waiting = find_changes(pipeline, shop, token)
for _ in load_changes(pipeline, shop, token, pages):
    pass

# Later, once the bulk_operations/finish webhook has arrived for these jobs
for _ in load_changes(pipeline, shop, token, jobs):
    pass
```

- `jobs` is plain JSON, so it can be stored or sent between machines.
- `load_changes` saves after each part of a large file. If it's killed, call it again with the same changes, on any machine, and it carries on from the last save.
- Shopify runs five bulk operations at once for each app on a shop. Entities that didn't get a slot are named in `waiting`: call `find_changes` again with those once a job finishes, or leave them for the next sync.
- Pass the same `entities` to both functions if you've changed them.
- Run one load at a time for each store, as its tables share one cursor.

## Plain Parquet files

With `pip install "dlt-shopify[flat]"`, `write_flat_files` runs your SQL over the tables with DuckDB and writes each result to one Parquet file, for readers that don't need Delta:

```python
from dlt_shopify.flat_files import write_flat_files

write_flat_files(
    pipeline,
    changes=[*pages, *jobs],
    queries={"stock": "SELECT id, sku, inventory_quantity FROM product_variants"},
    url="s3://bucket/flat/{name}/my-shop.parquet",
)
```

Only queries that read a changed entity are run.

## Contributing

```bash
make deps
make check test
```

Merging to `main` updates a draft release. Publishing the draft publishes that version to PyPI.

Not affiliated with Shopify or dltHub. MIT licensed.
