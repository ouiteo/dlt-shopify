"""What can go wrong talking to Shopify, so callers can tell the cases apart."""


class ShopifyError(Exception):
    """Shopify answered with errors instead of data. The base of every other error here."""


class MissingScopeError(ShopifyError):
    """The app can't read something it asked for. Some fields, such as a location's name, need a scope of
    their own on top of the one their connection needs."""


class ThrottledError(ShopifyError):
    """Shopify kept throttling the query after every retry."""


class ShopUnavailableError(ShopifyError):
    """The shop is closed, frozen for an unpaid bill, or gone."""


class BulkOperationError(ShopifyError):
    """A bulk query failed, was cancelled or expired before its file was ready."""
