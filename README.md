# dazsqlcheck

[![CI](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/ci.yml/badge.svg)](https://github.com/pedrobtz/py-dazsqlcheck/actions/workflows/ci.yml)

Checks the queries your PySpark functions build, in CI, without Spark, Java or
access to the data.

> **Not usable yet.** The design is written and the first stage is next. What
> follows is the plan, not a manual.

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

## Development

```sh
uv sync
uv run pytest
```

## Licence

MIT
