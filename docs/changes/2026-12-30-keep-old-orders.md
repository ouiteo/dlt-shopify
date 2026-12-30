# Keep orders that Shopify stops returning

- **Changing the fields you ask for no longer wipes older orders.** It used to replace the whole table with what Shopify still returns, which is 60 days of orders for an app without `read_all_orders`.
- **Kept orders have nulls in the new fields,** as there's no way to ask for them.
- **Only orders do this by default.** For anything else, replacing the table also clears out records whose deletion was missed. Set `keep_unreturned` on an entity to change it.
- **It takes more memory than replacing,** depending mostly on the size of each part rather than the table.

```mermaid
flowchart TD
    A[An entity's fields change] --> B[Fetch it all again from its start]
    B --> C{keep_unreturned?}
    C -->|"No: most entities"| D[Replace the table]
    C -->|"Yes: orders"| E[Merge into the table]
    E --> F[Records that didn't come back stay]
    E --> G[Deleted records go]
```

## Memory

Made-up orders with two lines each, on a laptop, so only the differences mean much:

| Orders | Parts | Replacing | Merging |
|---|---|---|---|
| 240,000 | 8 | 858 MB | 1,116 MB |
| 480,000 | 16 | | 1,168 MB |
| 240,000 | 1, about the default size | 1,087 MB | 1,845 MB |

A merge lists the parents whose children might have been removed. Listing every one took 80,000 orders to 1,486 MB. It now lists only those changed since the last sync, as no others can have lost a child, which brought that down to 976 MB.

| File | Change | Reason |
|---|---|---|
| `src/dlt_shopify/__init__.py` | Merges when `keep_unreturned` is set, and lists only changed parents | Keeps old records, without the memory of a long list |
| `src/dlt_shopify/entities.py` | Adds `keep_unreturned`, on for orders | Shopify limits orders by age |
| `tests/` | Covers a kept record, a deleted one and a removed child, by page and by bulk file | Fails without the change |
| `README.md` | Says old orders are kept | It changes what a sync does |
