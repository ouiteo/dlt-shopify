"""Shopify GraphQL client: ordinary queries, and bulk queries from start to streamed JSONL."""

import json
import time
from collections.abc import Iterator
from typing import Any

from dlt.sources.helpers.requests import Client
from requests import HTTPError

from dlt_shopify.exceptions import (
    BulkOperationError,
    MissingScopeError,
    ShopifyError,
    ShopUnavailableError,
    ThrottledError,
)

# Telling child rows apart by __parentId relies on the ungrouped JSONL that 2026-01 and later return.
API_VERSION = "2026-07"

RUN_QUERY = """
mutation run($query: String!) {
  bulkOperationRunQuery(query: $query) {
    bulkOperation { id }
    userErrors { field message code }
  }
}
"""

GET_OPERATION = "query op($id: ID!) { node(id: $id) { ... on BulkOperation { status errorCode url } } }"

# Shopify runs five bulk queries at once for each app on a shop, whoever started them.
NO_FREE_SLOT = {"OPERATION_IN_PROGRESS", "LIMIT_REACHED"}

FINISHED = {"COMPLETED", "FAILED", "CANCELED", "EXPIRED"}
MAX_POLL_SECONDS = 5.0
THROTTLE_RETRIES = 5
# Payment Required for a frozen shop, Not Found for one that's closed, Locked for one Shopify has locked.
SHOP_UNAVAILABLE = {402, 404, 423}


class ShopifyClient:
    def __init__(self, shop: str, access_token: str) -> None:
        self.url = f"https://{shop}.myshopify.com/admin/api/{API_VERSION}/graphql.json"
        # Sent per request, not on the session: the bulk file download goes to Google Storage.
        self.headers = {"X-Shopify-Access-Token": access_token}
        # dlt's client retries 429s, 5xx and dropped connections, and keeps a session for each thread.
        self.client = Client()

    def graphql(self, query: str, variables: dict[str, Any] | None = None) -> Any:
        payload: dict[str, Any] = {"query": query, "variables": variables or {}}
        for attempt in range(THROTTLE_RETRIES + 1):
            try:
                body = self.client.post(self.url, json=payload, headers=self.headers).json()
            except HTTPError as error:
                if error.response is not None and error.response.status_code in SHOP_UNAVAILABLE:
                    raise ShopUnavailableError(str(error)) from error
                raise
            errors = body.get("errors")
            if not errors:
                return body["data"]
            codes = {error.get("extensions", {}).get("code") for error in errors if isinstance(error, dict)}
            if "ACCESS_DENIED" in codes:
                raise MissingScopeError(errors)
            if "THROTTLED" not in codes:
                raise ShopifyError(errors)
            # Throttling comes back as a 200, so dlt's client doesn't retry it.
            if attempt < THROTTLE_RETRIES:
                time.sleep(2**attempt)
        raise ThrottledError(errors)

    def start_bulk_query(self, query: str) -> str | None:
        """Start a bulk query and return its operation id, or None when the app has no free slot for it."""
        result = self.graphql(RUN_QUERY, {"query": query})["bulkOperationRunQuery"]
        if errors := result["userErrors"]:
            if all(error["code"] in NO_FREE_SLOT for error in errors):
                return None
            raise ShopifyError(errors)
        return str(result["bulkOperation"]["id"])

    def wait_for_operation(self, operation_id: str) -> str | None:
        """Poll until the operation finishes, returning its result URL (None when it matched nothing).

        Callers on a durable runtime should wait on the bulk_operations/finish webhook instead.
        """
        delay = 1.0
        while (operation := self.graphql(GET_OPERATION, {"id": operation_id})["node"])["status"] not in FINISHED:
            time.sleep(delay)
            delay = min(delay * 1.5, MAX_POLL_SECONDS)
        if operation["status"] != "COMPLETED":
            raise BulkOperationError(operation)
        return operation["url"]  # type: ignore[no-any-return]

    def stream_jsonl(self, url: str, offset: int = 0) -> Iterator[tuple[int, dict[str, Any]]]:
        """Stream a bulk result file from a byte offset, giving each row with the offset just after it."""
        with self.client.get(url, stream=True, headers={"Range": f"bytes={offset}-"} if offset else {}) as response:
            for line in response.iter_lines(chunk_size=1 << 20):
                offset += len(line) + 1
                if line:
                    yield offset, json.loads(line)
