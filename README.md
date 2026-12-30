# dazsqlcheck

[![CI](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/ci.yml/badge.svg)](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/ci.yml)

Checks the queries your PySpark functions build, in CI, without Spark, Java or
access to the data.

> **Early days.** Step 1 below works. Steps 2 and 3, the checks themselves, are not
> built yet, and nothing is on PyPI.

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

A relationship to a column that does not exist, has another type or is no key raises an
error. Run `init` again when a table changes: it updates the columns and keeps the rest.
The file holds storage account names and table structures, so mind where you publish it.

## Development

```sh
uv sync
uv run pytest
```

## Licence

MIT
