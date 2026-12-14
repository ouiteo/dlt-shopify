"""Turns the Delta tables into plain Parquet files with SQL. Needs DuckDB: install dlt-shopify[flat]."""

import json
import logging
import tempfile
from collections.abc import Iterable, Mapping
from typing import Any, cast

import dlt
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from dlt.destinations.impl.filesystem.filesystem import FilesystemClient

from dlt_shopify import SOURCE_NAME

logger = logging.getLogger(__name__)

# Rows in each row group of a flat file.
ROW_GROUP_ROWS = 250_000


def write_flat_files(
    pipeline: dlt.Pipeline,
    changes: Iterable[str],
    queries: Mapping[str, str],
    url: str,
    columns: Mapping[str, Mapping[str, str]] | None = None,
) -> list[str]:
    """Run each DuckDB query that reads a changed entity's tables, replacing one plain Parquet file with its rows.

    Queries are keyed by the name of their file, which the url places in the pipeline's own destination, such as
    "s3://bucket/flat/{name}/store=my-shop/data.parquet". "FROM collections" copies a table as it is. They see
    timestamps in UTC without a timezone, for Athena, and not dlt's own columns.

    A column that has only ever been null doesn't exist, and nor does a table that has never had a row. Give the
    types of any a query relies on in columns, by table, and they read as null until they do. Include a table's
    id only if it may never have a row: the table then reads as empty, rather than holding the query back.

    Call this once load_changes has finished, even if it had nothing left to load: the run before may have
    been killed between the two. Returns the names of the files written. A query is left out until every table
    it reads exists or may be empty, and then runs when the last of them is loaded.
    """
    pipeline.sync_destination()
    changed = set(changes)
    expected = columns or {}
    resources = {str(table["name"]): table["resource"] for table in pipeline.schemas[SOURCE_NAME].data_tables()}
    may_be_empty = {table for table, types in expected.items() if "id" in types}
    with (
        pipeline.destination_client(SOURCE_NAME) as client,
        tempfile.TemporaryDirectory() as spill,
        # Most of the memory goes on reading Delta and writing Parquet, which happen outside DuckDB.
        duckdb.connect(config={"TimeZone": "UTC", "temp_directory": spill, "memory_limit": "25%"}) as db,
    ):
        client = cast(FilesystemClient, client)
        fs = client.fs_client
        due: dict[str, set[str]] = {}
        for name, query in queries.items():
            tables = _tables_read(db, query)
            if missing := tables - resources.keys() - may_be_empty:
                logger.warning("Skipping %s: no table yet called %s", name, ", ".join(sorted(missing)))
            elif any(resources.get(table) in changed for table in tables):
                due[name] = tables
        for table in set().union(*due.values()):
            rows = client.load_open_table("delta", table).to_pyarrow_dataset() if table in resources else None
            _create_view(db, table, rows, expected.get(table, {}))
        for name in due:
            path = url.format(name=name)
            if client.is_local_filesystem:
                fs.makedirs(client.pathlib.dirname(path), exist_ok=True)
            rows = db.sql(queries[name]).to_arrow_reader(ROW_GROUP_ROWS)
            # Closing a file publishes it, even after an error. The transaction only does so on success.
            with (
                fs.transaction,
                fs.open(path, "wb") as file,
                pq.ParquetWriter(file, rows.schema, compression="zstd") as writer,
            ):
                for batch in rows:
                    writer.write_batch(batch)
    return list(due)


def _tables_read(db: duckdb.DuckDBPyConnection, query: str) -> set[str]:
    """The tables a query reads, from its syntax alone: get_table_names fails on a COLUMNS() pattern."""
    parsed = json.loads(db.execute("SELECT json_serialize_sql(?::VARCHAR)", [query]).fetchall()[0][0])
    if parsed["error"]:
        raise ValueError(f"Can't parse query: {parsed['error_message']}")
    tables: set[str] = set()
    steps: set[str] = set()
    nodes: list[Any] = [parsed]
    while nodes:
        node = nodes.pop()
        if isinstance(node, dict):
            if node.get("type") == "BASE_TABLE":
                tables.add(node["table_name"])
            steps.update(step["key"] for step in node.get("cte_map", {}).get("map", []))
            nodes += node.values()
        elif isinstance(node, list):
            nodes += node
    return tables - steps


def _create_view(db: duckdb.DuckDBPyConnection, table: str, rows: Any, expected: Mapping[str, str]) -> None:
    fields = {field.name: field.type for field in rows.schema} if rows else {}
    columns = [
        f'"{name}"::TIMESTAMP AS "{name}"' if pa.types.is_timestamp(kind) else f'"{name}"'
        for name, kind in fields.items()
        if not name.startswith("_dlt_")
    ]
    columns += [f'NULL::{kind} AS "{name}"' for name, kind in expected.items() if name not in fields]
    source = db.from_arrow(rows) if rows else db.sql("SELECT 1 WHERE false")
    source.project(", ".join(columns)).create_view(table)
