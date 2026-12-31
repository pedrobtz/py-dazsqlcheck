"""Write contracts/retail.odcs.yaml from Delta tables, and declare the keys Delta cannot know.

In a real project the tables exist. Here they are created, empty, in a temporary folder.
"""

import os
import sys
import tempfile
from pathlib import Path

from acme.locations import location
from deltalake import DeltaTable, Field, Schema
from deltalake.schema import ArrayType, MapType, PrimitiveType, StructType

import dazsqlcheck as dsc

CONTRACT = Path(__file__).parent / "contracts" / "retail.odcs.yaml"

# `!` marks a column that is never NULL.
TABLES = {
    "customers": "customer_id long!, email string, first_name string, last_name string, "
    "country_code string, marketing_opt_in boolean, created_at timestamp",
    "customer_history": "customer_id long!, segment string, valid_from timestamp!, "
    "valid_to timestamp, is_current boolean",
    "countries": "country_code string!, country_name string, vat_rate decimal(5,4), "
    "currency string",
    "fx_rates": "currency string!, rate_date date!, rate_to_eur decimal(18,8)",
    "stores": "store_id integer!, store_name string, country_code string, opened_on date",
    "products": "product_id long!, sku string, product_name string, category_id integer, "
    "list_price decimal(10,2), attributes map",
    "categories": "category_id integer!, category_name string, parent_category_id integer",
    "orders": "order_id long!, customer_id long, store_id integer, channel string, "
    "status string, currency string, ordered_at timestamp, shipping struct",
    "order_lines": "order_id long!, line_no integer!, product_id long!, quantity integer, "
    "unit_price decimal(10,2), discount decimal(10,2)",
    "payments": "payment_id long!, order_id long, method string, amount decimal(12,2), "
    "paid_at timestamp, status string",
    "refunds": "refund_id long!, order_id long, line_no integer, quantity integer, "
    "amount decimal(12,2), refunded_at timestamp",
    "stock_movements": "movement_id long!, product_id long!, store_id integer!, "
    "moved_at timestamp, quantity integer, reason string",
    "web_events": "event_id string!, visitor_id string, customer_id long, event_type string, "
    "page_url string, event_at timestamp, payload string",
    "campaigns": "campaign_id long!, campaign_name string, channel string, starts_on date, "
    "ends_on date, budget decimal(12,2)",
    "daily_revenue": "order_date date, country_code string, revenue_eur decimal(18,2), orders long",
    "customer_summary": "customer_id long!, country_code string, orders long, "
    "last_ordered_at timestamp, status string",
}

TEXT = PrimitiveType("string")
NESTED = {
    "map": MapType(TEXT, TEXT, True),
    "struct": StructType(
        [Field("city", TEXT), Field("postcode", TEXT), Field("tags", ArrayType(TEXT, True))]
    ),
}

KEYS = {
    "customers": ["customer_id"],
    "customer_history": ["customer_id", "valid_from"],
    "countries": ["country_code"],
    "fx_rates": ["currency", "rate_date"],
    "stores": ["store_id"],
    "products": ["product_id"],
    "categories": ["category_id"],
    "orders": ["order_id"],
    "order_lines": ["order_id", "line_no"],
    "payments": ["payment_id"],
    "refunds": ["refund_id"],
    "stock_movements": ["movement_id"],
    "web_events": ["event_id"],
    "campaigns": ["campaign_id"],
    "customer_summary": ["customer_id"],
}

RELATIONSHIPS = [
    ("customers.country_code", "countries.country_code"),
    ("customer_history.customer_id", "customers.customer_id"),
    ("stores.country_code", "countries.country_code"),
    ("products.category_id", "categories.category_id"),
    ("categories.parent_category_id", "categories.category_id"),
    ("orders.customer_id", "customers.customer_id"),
    ("orders.store_id", "stores.store_id"),
    ("order_lines.order_id", "orders.order_id"),
    ("order_lines.product_id", "products.product_id"),
    ("payments.order_id", "orders.order_id"),
    ("stock_movements.product_id", "products.product_id"),
    ("stock_movements.store_id", "stores.store_id"),
    ("web_events.customer_id", "customers.customer_id"),
    ("customer_summary.customer_id", "customers.customer_id"),
]


def fields(columns: str) -> list[Field]:
    """Read the short form of TABLES. A comma inside a type has no space after it."""
    result = []
    for column in columns.split(", "):
        name, kind = column.split(" ")
        required, kind = kind.endswith("!"), kind.rstrip("!")
        result.append(Field(name, NESTED.get(kind) or PrimitiveType(kind), nullable=not required))
    return result


def make_contract(folder: Path) -> dsc.Contract:
    """Create the tables under a folder, and a contract that places them in Acme's lake."""
    os.environ["ACME_LAKE"] = (folder / "lake").as_posix()
    paths = {name: location(name) for name in TABLES}
    lake = os.environ.pop("ACME_LAKE")
    for name, columns in TABLES.items():
        DeltaTable.create(paths[name], Schema(fields(columns)))
    file = folder / CONTRACT.name
    dsc.init_contract(paths, file)
    text = file.read_text(encoding="utf-8").replace(lake, location("orders").rsplit("/", 2)[0])
    file.write_text(text, encoding="utf-8")
    contract = dsc.load_contract(file)
    for name, columns in KEYS.items():
        contract.set_key(name, *columns)
    for column, to in RELATIONSHIPS:
        contract.relate(column, to)
    contract.relate(
        ["refunds.order_id", "refunds.line_no"], ["order_lines.order_id", "order_lines.line_no"]
    )
    contract.save()
    return contract


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        make_contract(Path(folder))
        CONTRACT.write_bytes((Path(folder) / CONTRACT.name).read_bytes())
    print(f"wrote {CONTRACT}", file=sys.stderr)
