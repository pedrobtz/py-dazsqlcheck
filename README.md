# dazsqlcheck

[![CI](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/ci.yml/badge.svg)](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/ci.yml)

Checks the queries your PySpark functions build, in CI, without Spark, Java or
access to the data.

> **Early days.** Unknown columns, unknown tables and undeclared joins are found.
> Many-to-many joins and sums that count a row twice are not yet, and nothing is on PyPI.

A wrong join in PySpark rarely fails. It returns plausible numbers. dazsqlcheck
is meant to catch that when the code changes:

1. **Describe the tables once.** A command copies the schemas of your Delta
   tables into an [ODCS](https://bitol-io.github.io/open-data-contract-standard/)
   file. You add what Delta does not store: keys, and how tables relate.
2. **Point a test at your function.** It stays ordinary PySpark, with nothing
   from this package in it.
3. **CI checks it against the file**: columns that do not exist and joins you
   never declared, then many-to-many joins and sums that count a row twice.

The [design](.agents/design.md) says how, what was tried so far, and which tools
do something similar. The [roadmap](.agents/roadmap.md) has the order of work.

## Describe your tables

Give `init` the full paths of your Delta tables. It reads their logs, not their rows, and
signs in to Azure with the Azure CLI unless `AZURE_` environment variables say otherwise.

```sh
pip install "dazsqlcheck[init] @ git+https://github.com/pedrobtz/py-dazsqlcheck"
dazsqlcheck init \
  abfss://sales@myaccount.dfs.core.windows.net/gold/customers \
  abfss://sales@myaccount.dfs.core.windows.net/gold/orders \
  -o contracts/sales.odcs.yaml
```

Then add what Delta does not know, in the file itself or in Python:

```python
import dazsqlcheck as dsc

contract = dsc.load_contract("contracts/sales.odcs.yaml")
contract.set_key("customers", "customer_id")
contract.relate("orders.customer_id", "customers.customer_id")
contract.save()
```

A table is called after its last folder. If that is not its name, write `orders=PATH`, or
pass names with their paths from Python:

```python
dsc.init_contract({"orders": path_of("orders")}, "contracts/sales.odcs.yaml")
```

A relationship to a column that does not exist, has another type or is no key raises an
error. Run `init` again when a table changes: it updates the columns and keeps the rest.
The file holds storage account names and table structures, so mind where you publish it.

## Check a function

Say in a test which table each DataFrame is. The function stays as it is:

```python
import dazsqlcheck as dsc
from jobs import build_revenue

contract = dsc.load_contract("contracts/sales.odcs.yaml")


def test_build_revenue():
    dsc.check(build_revenue, contract, items="order_items").assert_ok()
```

`orders: DataFrame` needs no mention when the contract has a table `orders`. Other
parameters get values through `args={...}`. The function may also open tables itself, use
`spark.sql`, or write its result. It really runs, in a process of its own; only Spark is
replaced.

```text
jobs:build_revenue
  bound   orders <- orders (name)
  bound   items <- order_items (test)
  error   undeclared-join  jobs.py:14
          no declared relationship covers orders.customer_id = order_items.order_id
          declared between them: order_items.order_id -> orders.order_id
```

A join you mean to keep is allowed with a reason, under the name the report gives it. The
other joins of the function are still checked:

```python
meant = {"parcels.order_id = orders.order_id": "parcels has no key yet"}
dsc.check(parcel_report, contract, allow={"undeclared-join": meant}).assert_ok()
```

Some joins need no relationship, because they cannot repeat a row: of a table with a group,
the first row of each or the distinct values of the same table, and with a single row such as
a total. The keys in the contract are followed through each step to prove it.

If `jobs` imports a library that CI does not have, pass `"jobs:build_revenue"` as text, and
name the library's functions that open tables in `pyproject.toml`:

```toml
[tool.dazsqlcheck.readers]
"acme.lake.read_table" = "{0}"         # its first argument is the table's name
"acme.lake.latest_orders" = "orders"
```

The value may also be a table's location, or `"module:function"`: a function of yours that
gets the call's arguments and returns a name or a location.

Functions that write a table are named the same way. The DataFrame may be any argument:

```toml
[tool.dazsqlcheck.writers]
"acme.lake.write_table" = "{1}"        # write_table(df, "orders")
```

What else a module imports from that library matters only to the functions that use it.

[`examples/retail`](https://github.com/pedrobtz/py-dazsqlcheck/tree/main/examples/retail) is a whole project checked this way.

A `MERGE` is checked too. Its condition is a join like any other, so upserting `orders` into
a table `orders_gold` needs a relationship between their keys.

What cannot be checked is reported, never passed over: RDDs, `UPDATE` and Java calls are
errors, and code behind `count()` or `collect()` gives a warning, because it ran with a
made-up value.

## Development

```sh
uv sync
uv run pytest
```

## Licence

MIT
