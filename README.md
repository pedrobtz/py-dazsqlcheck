# dazsqlcheck

[![CI](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/full.yml/badge.svg?branch=main)](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/full.yml)
[![PyPI](https://img.shields.io/pypi/v/dazsqlcheck)](https://pypi.org/project/dazsqlcheck/)
[![Python](https://img.shields.io/pypi/pyversions/dazsqlcheck)](https://pypi.org/project/dazsqlcheck/)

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

Documentation: <https://pedrobtz.github.io/py-dazsqlcheck/>.

## Installation

```sh
pip install dazsqlcheck          # checks code
pip install "dazsqlcheck[init]"  # also reads Delta tables
```

It needs Python 3.11 or later.

## An example

`orders` has one row per order, and `order_items` one per line of an order. The contract says so.

```python
def spent(orders: DataFrame, order_items: DataFrame) -> DataFrame:
    both = orders.join(order_items, "order_id")
    return both.groupBy("customer_id").agg(F.sum("price"), F.sum("shipping"))
```

```python
import dazsqlcheck as dsc

contract = dsc.load_contract("contract.yaml")


def test_spent():
    dsc.check("jobs:spent", contract).assert_ok()
```

```text
jobs:spent
  bound   orders <- orders (name)
  bound   order_items <- order_items (name)
  error   fan-out  jobs.py:7
          sum(shipping) reads orders.shipping, but the join at jobs.py:6 repeats each orders
          row once per order_items row, so it counts more than once
```

The function really runs, in a process of its own; only Spark is replaced. What cannot be checked
is reported, never passed over.

## Learn more

- [Get started](https://pedrobtz.github.io/py-dazsqlcheck/user-guide/get-started.html) takes this example from nothing to a passing test.
- [Describe your tables](https://pedrobtz.github.io/py-dazsqlcheck/user-guide/describe-tables.html) copies the schemas of Delta tables on Azure or
  on disk, and tests keys on the data.
- [Check your functions](https://pedrobtz.github.io/py-dazsqlcheck/user-guide/check-functions.html), or [whole folders](https://pedrobtz.github.io/py-dazsqlcheck/user-guide/check-folders.html)
  from the command line.
- [What is reported](https://pedrobtz.github.io/py-dazsqlcheck/user-guide/findings.html) has every finding with an example, and what is never
  reported.
- [`examples/retail`](https://github.com/pedrobtz/py-dazsqlcheck/tree/main/examples/retail) is a
  whole project checked this way.
- The [design](https://github.com/pedrobtz/py-dazsqlcheck/blob/main/.agents/design.md) says how it
  works, and which tools do something similar.

## Development

```sh
uv sync
uv run pytest
```

## Licence

MIT
