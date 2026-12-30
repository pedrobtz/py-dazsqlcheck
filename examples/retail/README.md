# A retail lakehouse

A made-up company with 16 tables and 18 PySpark jobs, written as such jobs usually are, and
tested with dazsqlcheck. It needs neither Spark nor Java:

```sh
uv run --project ../.. pytest
```

| | |
| --- | --- |
| `retail/` | The jobs: DataFrame functions, a class, SQL, windows, JSON, a pivot, a MERGE |
| `acme/` | The company's own library. Jobs open and write tables by name, and it knows where they are |
| `contracts/retail.odcs.yaml` | The tables, their keys and relationships |
| `make_contract.py` | Writes the contract with `init_contract()`, then declares the keys |
| `tests/test_jobs.py` | One check per job. Read this first |

Five jobs join on something no relationship describes, such as an exchange rate by day, and
name that join and say why with `allow`. `tests/test_retail.py` in the repository plants mistakes in these jobs,
and lists those that are found and those that are not yet.
