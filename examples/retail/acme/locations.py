"""Where Acme's tables are stored."""

import os

LAKE = "abfss://lake@acme.dfs.core.windows.net"

FOLDERS = {
    "customers": "crm/a01",
    "customer_history": "crm/a02",
    "countries": "ref/b01",
    "fx_rates": "ref/b02",
    "stores": "ref/b03",
    "products": "catalog/c01",
    "categories": "catalog/c02",
    "orders": "sales/d01",
    "order_lines": "sales/d02",
    "payments": "sales/d03",
    "refunds": "sales/d04",
    "stock_movements": "stock/e01",
    "web_events": "web/f01",
    "campaigns": "web/f02",
    "daily_revenue": "gold/g01",
    "customer_summary": "gold/g02",
}


def location(name: str) -> str:
    """Return where a table is stored."""
    return f"{os.environ.get('ACME_LAKE', LAKE)}/{FOLDERS[name]}"
