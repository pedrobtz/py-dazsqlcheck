# dazsqlcheck

[![CI](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/ci.yml/badge.svg)](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/ci.yml)

Checks the queries your PySpark functions build, in CI, without Spark, Java or
access to the data.

> **Early days.** This is a first version: commands, options and settings may still change.

A wrong join in PySpark rarely fails. It returns plausible numbers. dazsqlcheck
is meant to catch that when the code changes:

1. **Describe the tables once.** A command copies the schemas of your Delta
   tables into an [ODCS](https://bitol-io.github.io/open-data-contract-standard/)
   file. You add what Delta does not store: keys, and how tables relate.
2. **Point a test at your function.** It stays ordinary PySpark, with nothing
   from this package in it.
3. **CI checks it against the file**: columns that do not exist, joins you never
   declared, sums that count a row twice, and rows that a join loses.

[What is reported](https://github.com/pedrobtz/py-dazsqlcheck/blob/main/docs/findings.md) lists every finding with an example, and what is
never reported. The [design](https://github.com/pedrobtz/py-dazsqlcheck/blob/main/.agents/design.md) says how it works, and which tools do
something similar. The [roadmap](https://github.com/pedrobtz/py-dazsqlcheck/blob/main/.agents/roadmap.md) has the order of work.

## Describe your tables

Give `init` the full paths of your Delta tables. It reads their logs, not their rows, and
signs in to Azure with the Azure CLI unless `AZURE_` environment variables say otherwise.

```sh
pip install "dazsqlcheck[init]"  # in CI, plain dazsqlcheck is enough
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

If your tables are opened by a function of your own library and have no path you know, give
that function and the names it takes. It runs in your Spark session and reads no rows:

```sh
dazsqlcheck init orders customers=gold.customers-v2 \
  --reader acme.lake.read_table -o contracts/sales.odcs.yaml
```

### Test keys on the data

The checks believe the contract. These commands compare it with the store, and need access:

```sh
dazsqlcheck init PATH... --test-keys -o contracts/sales.odcs.yaml  # test likely keys, then ask
dazsqlcheck verify -c contracts/sales.odcs.yaml                    # test what is declared
dazsqlcheck init --diff -o contracts/sales.odcs.yaml               # compare columns only
```

```text
holds        customers: key customer_id (1,204 rows read)
fails        orders: key order_id (98,310 rows read)
             12 values in 25 rows, such as 7041
holds        orders.customer_id -> customers.customer_id (98,310 rows read)
```

`verify` exits with 1 if a key repeats or is NULL, a relationship points at no row
(`--allow-orphans` accepts some), or a column that the contract calls `required` holds NULL. If
all holds, it records the date in the contract, and reports show it. `--sample` reads less:
it can refute a key and never confirms one. `init --diff` exits with 1 on a difference. Both
suit a scheduled job.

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
  error   many-to-many  jobs.py:14
          no declared relationship covers orders.customer_id = order_items.order_id, and
          neither side is known to have one row for each row of the other
          declared between them: order_items.order_id -> orders.order_id
```

A join you mean to keep is allowed with a reason, under the name the report gives it. The
other joins of the function are still checked:

```python
meant = {"parcels.order_id = orders.order_id": "parcels has no key yet"}
dsc.check(parcel_report, contract, allow={"undeclared-join": meant}).assert_ok()
```

A join can follow a declared relationship and still make a sum count twice:

```python
orders.join(items, "order_id").groupBy("customer_id").agg(F.sum("amount"))
```

```text
  error   fan-out  jobs.py:15
          sum(amount) reads orders.amount, but the join at jobs.py:14 repeats each orders row
          once per order_items row, so it counts more than once
```

Add up `order_items` per order first, and it passes. `sum(qty * amount)`, `max(amount)` and
`countDistinct("order_id")` were never wrong and are not reported. These findings can be
allowed by name too. [The others](https://github.com/pedrobtz/py-dazsqlcheck/blob/main/docs/findings.md) are listed with examples:

| Rule | |
| --- | --- |
| `many-to-many` | Neither side of a join has one row for each row of the other |
| `fan-out` | A sum, average, count of a column or list may hold a value twice |
| `repeated-source` | Several source rows of a `MERGE` may match one target row |
| `join-type` | A text column is compared with one of another type |
| `row-loss` (warning) | An inner join on a key that may be NULL, or a filter that undoes a left join |

Say what one row of the result stands for, and that is checked as well:

```python
dsc.check(build_revenue, contract, items="order_items", key="customer_id").assert_ok()
```

### Check whole folders

Tests are the main way. To check what has no test yet, put this in `pyproject.toml`:

```toml
[tool.dazsqlcheck]
contract = "contracts/sales.odcs.yaml"
paths = ["src"]
run = true  # agree that your code is imported and run. Or pass --run

[tool.dazsqlcheck.functions."jobs:build_revenue"]  # as in check()
tables = { items = "order_items" }
args = { min_date = "2026-01-01" }
```

```sh
dazsqlcheck list                             # functions and their tables; runs nothing
dazsqlcheck check                            # or: check src/jobs.py, check jobs:build_revenue
dazsqlcheck explain src/jobs.py::build_revenue
```

`explain` shows what one row stands for after each step:

```text
  src/jobs.py:6  join  one row per order_id, line_no
  src/jobs.py:7  agg   one row per customer_id
```

`check` takes every function that takes or returns a `DataFrame`, or takes a `SparkSession`. One
that it cannot run, such as a helper whose table is not known, is a warning, unless you named it.
It exits with 1 on an error, or on a warning with `--strict`. `--format json` is for other tools.

A comment on the line, or above it, allows a finding, in tests too:

```python
.agg(F.sum("amount"))  # dazsqlcheck: allow[fan-out] each order has one item
```

In a project with many findings, `dazsqlcheck check --baseline known.json --update-baseline`
writes them down. With `--baseline known.json`, or `baseline` in the settings, only new ones fail.

### Results and writes

`returns` compares the result with a table of the contract: its columns, their types and its
key. The function may say so itself, by `-> Annotated[DataFrame, "table:totals"]`.

```python
def test_per_customer():
    dsc.check(per_customer, contract, returns="totals").assert_ok()


def test_by_country():
    dsc.check(by_country, contract, totals=per_customer).assert_ok()
```

The second function takes the result of the first. If the first declares its result in its
annotation, that is what the second gets, so each mistake is reported where it is made.

A result that no store holds is a table with `physicalType: function`. This prints one to read,
correct and add to the contract:

```sh
dazsqlcheck infer jobs:per_customer -c contracts/sales.odcs.yaml --name totals
```

What a function writes to a table of the contract is compared with that table without being
asked. `writes={"/tmp/staging": "orders"}` names the table for another target.

Types follow Spark's rules. CI compares them, the names that are refused and the keys that are
followed with what Spark 4.3 does. A type that is not certain, such as that of
`amount * 1.19` in SQL, gives a warning; a `cast` in the code settles it.

### Joins, readers and writers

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
