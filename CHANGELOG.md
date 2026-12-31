# Changelog

## Unreleased

## 0.1.0 (2026-12-31)

- `check()` runs a PySpark function on empty stand-ins for its tables, without Spark or
  Java, and reports unknown and ambiguous columns, unknown tables and joins that follow no
  declared relationship. `Report.assert_ok()` fails the test. `allow` accepts a single join,
  or a rule, for a stated reason.
- `MERGE`, in SQL and by `DeltaTable.merge()`, is checked: its condition as a join, and the
  columns of each clause. A merge that is never executed is an error.
- Keys are followed through a job. A join of a table with itself needs no relationship if one
  side has one row per value of the columns compared: grouped, without duplicates, ranked to
  the first row, or by the table's own key. Nor does a join with a single row.
- Many-to-many joins and sums that may count a value twice are errors, and so is a `MERGE`
  in which several source rows may match one target row. An inner join on a foreign key
  that may be NULL, and a filter that undoes an outer join, are warnings. Each can be
  allowed by its join or its sum.
- `check(key=...)`, or `-> Annotated[DataFrame, "key:a, b"]` on the function, states the key
  that the result should have.
- `check(returns="totals")`, or `-> Annotated[DataFrame, "table:totals"]`, compares a result with
  a table of the contract: columns, types and keys. What is written to a table of the contract
  is compared with it too, and `writes={...}` names the table for any other target.
- A parameter can take the result of another function: `check(by_country, totals=per_customer)`.
  If that function declares its result, the declaration counts, and not what it does today.
- `dazsqlcheck infer` and `infer()` print what a function returns as an entry for the contract.
- `dazsqlcheck check` checks every function of files and folders, several at a time, with settings
  under `[tool.dazsqlcheck]`. `list` shows them and their tables without running code, and
  `explain` what one row stands for after each step. There is JSON output and a baseline of
  known findings.
- A website, <https://pedrobtz.github.io/py-dazsqlcheck/>, with a guide, every finding with an
  example and its correction, and a reference.
- A name that a `SELECT` gives is not known in its own `WHERE`, as in Spark.
- The columns of a `pivot` may be NULL, counts too, and are not equal to each other.
- A comment, `# dazsqlcheck: allow[rule] reason`, allows a finding on its line or the next.
- An unknown setting under `[tool.dazsqlcheck]` is an error.
- `dazsqlcheck verify` tests the keys, relationships and required columns of a contract on the
  stored rows, and records the date if all hold. Reports say when that was, and whether the
  contract has changed since.
- `dazsqlcheck init --test-keys` tests likely keys and relationships on the rows and asks which
  to declare. `init --diff` only compares columns, and exits with 1 on a difference. `init
  --reader` takes the columns from a function of your own library, in a Spark session. Without
  tables, `init` takes those of the contract.
- Types of expressions follow Spark's rules, decimals included, and are not guessed.
- A join of a text column with one of another type is an error.
- A field of a list of structs has the type of a list.
- SQL with subqueries inside subqueries is read in no time. Five levels took half a minute.
- `DataFrame.agg({"column": "sum"})` works.
- A join or merge on several conditions in one text, as `F.expr("a.x = b.x AND a.y = b.y")`, is
  read. It was reported as a join with no equality.
- A pytest plugin fails a test that makes a report and never looks at it.
- `examples/retail`: 18 jobs of a made-up retailer, with their contract and tests.
- `[tool.dazsqlcheck.readers]` in `pyproject.toml` names the functions of other libraries
  that return a stored table, by its name or its location, and `[tool.dazsqlcheck.writers]`
  those that write one.
- Contracts know a table by its physical name, its `aliases` and its Databricks name too.
  Two tables with one name are refused.
- `dazsqlcheck init` and `init_contract()` copy the schemas of Delta tables into an ODCS
  contract, or bring one up to date. They read the Delta logs and no rows.
- `load_contract()` and `Contract` read a contract, add keys and relationships, and save it.
  The rest of the file stays as it was, comments included.
- Package structure and the `dazsqlcheck --version` command.
