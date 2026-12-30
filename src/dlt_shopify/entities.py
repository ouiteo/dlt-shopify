"""Entities the source can pull. Adding one is a new Entity here, nothing else.

Tables are named after the GraphQL connections and dlt snake_cases them, so productVariants loads
into product_variants and the lineItems of orders into orders__line_items.
"""

import hashlib
from collections.abc import Set
from dataclasses import dataclass, field, replace

# The largest page costs under half of Shopify's 1,000-point limit for one query. Bulk queries ignore both.
PAGE_SIZE = 100
NESTED_PAGE_SIZE = 250


@dataclass(frozen=True)
class Child:
    """A connection nested in an entity, loaded into its own table."""

    connection: str
    fields: str
    # The updated_at filter applies to these rows rather than to their parents. A row that doesn't come
    # back is then unchanged. Otherwise every child comes back, and one that doesn't has been removed.
    filtered: bool = False
    # For rows with no id of their own: the nested object whose id tells them apart.
    key: str = ""
    # Adds a position column. It only gives the order of rows within a parent, and has gaps.
    ordered: bool = False
    # Needed as well as the entity's own scope. The child is left out without it.
    scope: str = ""


@dataclass(frozen=True)
class Entity:
    """A top-level connection. Leave updatedAt out of child fields unless the child is filtered: the
    cursor follows every updatedAt that comes back."""

    name: str
    fields: str
    scope: str
    child: Child | None = None
    # Extra fields by the scope they need, left out when the app doesn't have it.
    scoped_fields: dict[str, str] = field(default_factory=dict)
    args: str = ""
    # False when the connection can't be filtered by updated_at, so every query returns all of it.
    filtered: bool = True
    # Subject type of its "destroy" events, for entities Shopify records deletions of.
    deleted_event: str | None = None
    # The connection to query, when the entity is named something else.
    connection: str = ""
    # Sync only the records with these ids. Adding one fetches it, and removing one deletes its rows.
    only: frozenset[str] | None = None
    # How far back the first sync goes, as a UTC time such as 2026-01-31T00:00:00Z. Everything, when it's None.
    start: str | None = None
    # Shopify can stop returning a record without it being deleted. This keeps those when changed fields mean
    # syncing it all again, with nulls in any new ones. That takes more memory than replacing the table. Only for
    # entities filtered by updated_at.
    keep_unreturned: bool = False

    def __post_init__(self) -> None:
        if not self.filtered and (self.only is not None or self.start):
            raise ValueError(f"{self.name} can't be limited, because Shopify can't filter it by updated_at")

    @property
    def root(self) -> str:
        return self.connection or self.name

    @property
    def shape(self) -> str:
        """Differs when the entity would ask Shopify for something else, whichever ids it's limited to."""
        query = replace(self, only=self.only and frozenset()).bulk_query(None)
        return hashlib.sha256(" ".join(query.split()).encode()).hexdigest()[:16]

    @property
    def has_updated_at(self) -> bool:
        return "updatedAt" in self.fields

    def for_scopes(self, granted: Set[str]) -> "Entity | None":
        """The entity with only the fields these scopes can read, or None when they can't read it at all."""

        def can_read(scope: str) -> bool:
            return scope in granted or scope.replace("read_", "write_") in granted

        if not can_read(self.scope):
            return None
        extra = [fields for scope, fields in self.scoped_fields.items() if can_read(scope)]
        child = self.child if self.child and can_read(self.child.scope or self.scope) else None
        return replace(self, fields=" ".join([self.fields, *extra]), scoped_fields={}, child=child)

    def bulk_query(self, updated_since: str | None, added: Set[str] = frozenset()) -> str:
        return f"{{ {self._query(updated_since, added)} }}"

    def page_query(self, updated_since: str | None, added: Set[str] = frozenset()) -> str:
        return f"{{ {self._query(updated_since, added, f'first: {PAGE_SIZE}', 'pageInfo { hasNextPage }')} }}"

    def _filter(self, updated_since: str | None, added: Set[str]) -> str:
        """What changed since the cursor. Ids added since then are wanted whether they changed or not."""
        changed = f"updated_at:>='{updated_since}'" if updated_since else ""
        if self.only is None:
            return changed
        if not changed:
            return _any_id(self.only)
        kept = self.only - added
        wanted = [_any_id(added)] if added else []
        if kept:
            wanted.append(f"({changed} AND {_any_id(kept)})")
        return " OR ".join(wanted)

    def _query(self, updated_since: str | None, added: Set[str], args: str = "", page_info: str = "") -> str:
        search = self._filter(updated_since, added)
        changed = f'query: "{search}"' if search else ""
        fields = self.fields
        if self.child:
            child_args = _args(f"first: {NESTED_PAGE_SIZE}", changed if self.child.filtered else "")
            fields += f" {self.child.connection}{child_args} {{ edges {{ node {{ {self.child.fields} }} }} }}"
        root_args = _args(args, self.args, changed if self.filtered else "")
        return f"{self.root}{root_args} {{ {page_info} edges {{ node {{ {fields} }} }} }}"


def _any_id(ids: Set[str]) -> str:
    return f"({' OR '.join('id:' + gid.rpartition('/')[-1] for gid in sorted(ids))})"


def _args(*args: str) -> str:
    given = ", ".join(arg for arg in args if arg)
    return f"({given})" if given else ""


MONEY = "shopMoney { amount currencyCode }"

ORDERS = Entity(
    name="orders",
    scope="read_orders",
    args="sortKey: UPDATED_AT",
    deleted_event="ORDER",
    # An app without read_all_orders only gets the last 60 days.
    keep_unreturned=True,
    fields=f"""
        id name createdAt updatedAt processedAt cancelledAt
        displayFinancialStatus displayFulfillmentStatus sourceName publication {{ id }}
        totalPriceSet {{ {MONEY} }}
    """,
    scoped_fields={"read_customers": "customer { id }"},
    child=Child(
        connection="lineItems",
        fields=f"""
            id quantity currentQuantity sku
            product {{ id }} variant {{ id }}
            originalUnitPriceSet {{ {MONEY} }}
            discountedTotalSet {{ {MONEY} }}
            totalDiscountSet {{ {MONEY} }}
            lineItemGroup {{ id productId variantId }}
        """,
    ),
)

PRODUCTS = Entity(
    name="products",
    scope="read_products",
    args="sortKey: UPDATED_AT",
    deleted_event="PRODUCT",
    fields="""
        id title handle status vendor productType tags createdAt updatedAt publishedAt totalInventory
        featuredMedia { preview { image { url } } }
    """,
    child=Child(
        connection="resourcePublicationsV2", fields="publication { id }", key="publication", scope="read_publications"
    ),
)

# Not a child of products: a variant can change without its product's updatedAt moving.
PRODUCT_VARIANTS = Entity(
    name="productVariants",
    scope="read_products",
    deleted_event="PRODUCT_VARIANT",
    fields="""
        id title sku barcode price compareAtPrice inventoryPolicy inventoryQuantity createdAt updatedAt
        product { id }
    """,
    scoped_fields={
        "read_inventory": "inventoryItem { id tracked unitCost { amount } measurement { weight { unit value } } }"
    },
)

COLLECTIONS = Entity(
    name="collections",
    scope="read_products",
    args="sortKey: UPDATED_AT",
    deleted_event="COLLECTION",
    fields="""
        id title handle updatedAt sortOrder productsCount { count } image { url }
        ruleSet { appliedDisjunctively rules { column relation condition } }
    """,
    child=Child(connection="products", fields="id", ordered=True),
)

PUBLICATIONS = Entity(
    name="publications",
    scope="read_publications",
    filtered=False,
    fields="id catalog { id title }",
    child=Child(connection="channels", fields="id name handle"),
)

LOCATIONS = Entity(
    name="locations",
    scope="read_inventory",
    args="includeInactive: true",
    filtered=False,
    fields="id name isActive createdAt updatedAt",
    child=Child(
        connection="inventoryLevels",
        fields='id updatedAt item { id } quantities(names: ["available", "on_hand"]) { name quantity }',
        filtered=True,
    ),
)

ENTITIES = {
    entity.name: entity for entity in (ORDERS, PRODUCTS, PRODUCT_VARIANTS, COLLECTIONS, PUBLICATIONS, LOCATIONS)
}
