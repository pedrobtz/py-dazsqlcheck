# dazsqlcheck: design

- **Status:** Adopted on 2026-12-30 from RFC 0096 of `pedrobtz/packages`.
  This file is now the single source of truth for what the package is and
  why. A decision that changes it is made here, with a dated reason.
  Whether to go beyond Stage 2 is decided on real code (Q1). Section 15
  separates what the maintainer raised or decided, what was proposed in
  discussion and not objected to, and what the RFC added or changed.
- **Date:** 2026-12-29; revised 2026-12-30.
- **Package:** `dazsqlcheck`, a Python package, command-line tool and
  pytest plugin (repository `pedrobtz/py-dazsqlcheck`;
  distribution, import and command name `dazsqlcheck`). The maintainer
  chose the name on 2026-12-30. `https://pypi.org/pypi/dazsqlcheck/json`
  returned 404 that day; PyPI can still refuse a name at registration. It
  follows `py-dazdiff`'s layout: `pyproject.toml` with hatchling, `uv`,
  ruff, pytest. Python >= 3.11. MIT. In the family, `dazapiz` signs
  `init` in to Azure and `dazdiff` is a candidate for comparing tables
  in tests.
- **Source:** a prototype run on 2026-12-29 (§6.2, §12.1), with Python
  3.13.18, sqlframe 4.13.4, sqlglot 30.41.0, duckdb 2.0.1 and
  pyspark-client 4.3.0 on macOS arm64; the Open Data Contract Standard at
  tag `v3.2.0`, with the example of §3 validated against its JSON schema;
  the sources of §18, read by three research passes and spot-checked.
  §1.2 says how each kind of claim is marked. The prototype was throwaway
  and is not kept. [roadmap.md](roadmap.md) says what has been built since.

## 1. What dazsqlcheck is

"SQL" in the name means the query a function builds, whether it is
written with the DataFrame API or as SQL text.

Delta tables on Azure storage carry column names, types and nullability
in their logs, and nothing else. Which columns identify a row, and how
tables relate, is recorded nowhere unless someone declared keys in
Databricks, which most users of the same storage have not. PySpark code
over those tables changes, and a wrong join does not fail. It returns
plausible numbers: a many-to-many join, or a sum taken after a join that
repeated its rows.

`dazsqlcheck` checks the PySpark code that reads the store, not the
stored data. The user declares tables, keys and relationships once, in an
Open Data Contract Standard (ODCS) file kept in git, and chooses which
functions to protect. Each later change to those functions is rechecked,
in CI, without a cluster and without a JVM. The check runs the function
on schema-only stand-ins for its inputs, reads the query plan that
results, and works out what one row of every intermediate result
represents: its grain.

The model behind it is a signature for each function (D36): `foo` takes
tables with schemas A and B and must return a table with schema X, where
A and B come from the store or from other functions. A schema here is
columns, types, nullability and keys. Section 5.2 has the details.

> **Declare keys and relationships once; prove, for each protected
> function, that its columns exist, its joins follow the declarations,
> and no aggregate counts a row twice. What cannot be proven is reported
> as unknown, never as a pass.**

The setting it is built for is CI with no access to Azure (D33).
Developers and production jobs can reach the store; the CI runner
cannot, and should not need a credential to test a pull request.

| Step | Who runs it | Reaches Azure |
| --- | --- | --- |
| `init`: copy schemas into ODCS | A developer | Yes, Delta logs only; rows with `--test-keys` |
| Add keys and relationships | A developer, by hand | No |
| `check` and pytest | CI, on every pull request | No |
| `init --diff`, `verify` | A developer or scheduled job | Yes |

The committed contract is all that CI knows about the store.

### 1.1 What dazsqlcheck is not

- Not a data-quality tool. It does not validate stored rows in CI or in
  production jobs. It reads rows only on request: `init
  --test-keys` (§10) tests proposed keys and relationships, and `verify`
  repeats those tests.
- Not a contract platform. It reads a subset of ODCS (§4) and ignores
  the rest of the file.
- Not a Spark emulator for running jobs, a lineage tool or a style
  linter.
- Not a complete type checker. It infers result types for a fixed list
  of Spark expressions (§5.2) and says "unknown" for the rest.
- Not a proof about the data. Declared keys are assumptions, because
  neither Delta nor Databricks enforces them (§2.5). Every report says
  which assumptions a verdict rests on.

### 1.2 How claims in this RFC are marked

- **Measured:** run in throwaway scripts on 2026-12-29 and 30. The
  results are in §5.1 to §5.3, §6.2, §9.2 and §12.
- **Read:** taken from source code, a specification or official
  documentation. Most reading was done by three research passes that
  reported file paths and quotations; this RFC spot-checked the ODCS
  release tag, five tools' PyPI metadata, the figures quoted from two
  papers, and reran the Spark Connect experiment.
- **Conjecture:** design not yet tried. Sections 7 to 10 are conjecture
  except where they say measured.

## 2. Prior art

### 2.1 Static grain checkers for SQL exist

The discussion that led to this RFC assumed nobody checks code against
declared keys to find fan-out. That is wrong for SQL. At least eight
tools do, most first released in 2026 (read: READMEs and PyPI
metadata):

- **[querygate-spark](https://github.com/vchaurasia95/querygate-spark-sql)**
  0.7.2 (Apache-2.0, 2 stars) checks Spark SQL text through SQLGlot. Its
  rules include `join_fanout`, `unknown_column`, `unknown_table` and
  `join_type_mismatch`. Keys come from a DDL file, YAML, a dbt manifest
  or Unity Catalog constraints, and are followed through GROUP BY,
  DISTINCT and `ROW_NUMBER() = 1`.
- **[grainlint](https://github.com/e-gregory/grainlint)** (created
  2026-12-23, MIT, not on PyPI) types each query with candidate keys,
  functional dependencies, NOT NULL and constants, and reports fan-out,
  unknown granularity and double counting. It depends only on SQLGlot.
- **grainguard** 0.1.0, **sqlsure** 0.1.1, **dblect** 0.1.0 and
  **graincheck** 0.2.0 (BSL 1.1) work on dbt projects: `unique` and
  `relationships` tests become grain and cardinality, with fan-out and
  chasm-trap rules.
- **wrongnumber** and **sqlsift** have fan-out rules over DDL or
  replayed migrations.

All take SQL text. None takes DataFrame-API code, and none reads ODCS.
Two papers give the theory: "Grain Theory" (arXiv:2601.00995) has
inference rules for relational operators, a decision procedure and a
Lean 4 mechanisation, and sketches a typed `GrainedDataFrame[G]` for
PySpark in an appendix; its companion (arXiv:2608.12375) describes a
typed PySpark framework that generates code and has no public release.
"Mind the Trap" (arXiv:2611.29009) reports that in 14 public dbt
projects a linter could not tell the grain of 463 of 765 joins, because
keys were not declared. That figure is the main risk here too (§14).

### 2.2 PySpark without a JVM

- **[SQLFrame](https://github.com/eakmanrq/sqlframe)** 4.13.4 (MIT)
  implements the PySpark DataFrame API over SQLGlot. Each DataFrame
  holds a SQLGlot `Select`, and a "standalone" session needs no engine.
  It has no notion of keys. Measured in §6.2.
- **Sparkless** 4.20.0 (MIT, apparently mock-spark's successor) runs
  the API on Polars through a Rust extension. Its documentation shows
  no inspectable plan.
  **mock-pyspark** 0.0.5 computes eagerly on PyArrow. Neither helps a
  plan analysis.
- **Spark Connect's client** builds plan protos with no server
  (measured, §6.3), but leaves every column unresolved.

### 2.3 PySpark typing, testing and lint tools

Read in source or documentation; none knows keys or cardinality.

- **typedspark** 1.7.1 types DataFrames by schema class. Joins return a
  plain `DataFrame`, so the result is re-wrapped by hand; validation
  needs a live session.
- **pandera** 0.37.1 validates live PySpark DataFrames; its uniqueness
  check is a Spark action on data.
- **chispa**, `pyspark.testing`, spark-testing-base and pytest-spark
  compare data or schemas of live DataFrames.
- **sparklineage**, databricks-labs-pylint, pyspark-antipattern and
  similar linters match source text or need `df._jdf`. The join rules
  among them flag only cross joins.
- **Databricks DQX, Lakeflow expectations, Great Expectations, Soda,
  Deequ** and **datacontract-cli**'s `test` check rows, not code.
- **dbt** unit tests and its `unique`, `not_null` and `relationships`
  tests run on data. SQLMesh's `grain` and `references` drive table
  diffs and automatic joins and are not checked against queries.
- **Semantic layers** take a declared cardinality and make fan-out
  harmless or impossible: Looker's symmetric aggregates and Cube
  rewrite the aggregate, Malloy (`join_one`, `join_many`) and dbt
  MetricFlow also refuse some joins. They trust the declaration, and
  they act only on queries they generate. Power BI alone tests the
  "one" side when data loads.

### 2.4 Optimisers and theory

Key propagation is settled theory and standard optimiser practice. It
was never offered to users as a diagnostic.

- Paulley's thesis (Waterloo, 2000) gives rules per operator with
  **strict** and **lax** dependencies, the distinction that makes NULLs
  and outer joins tractable (§7). Its Theorem 11 shows that for
  select-project-join queries a failed uniqueness proof always has a
  two-row counterexample, which is why small generated witnesses
  suffice (§7.4).
- **CockroachDB** (`pkg/sql/opt/props/func_dep.go`, `multiplicity.go`)
  implements it and adds join multiplicity: whether a join repeats rows
  of a side, and whether it drops them. That is the analysis this RFC
  needs. Its licence is source-available, so it is read for ideas and
  no code or test is copied.
- **Apache Calcite** (`RelMdUniqueKeys`, `RelMdColumnUniqueness`) and
  **Spark Catalyst** (`DistinctKeyVisitor`, since 3.3.0) propagate
  keys. Spark seeds them only from aggregates and DISTINCT, never from
  declared constraints, and `distinctKeys` needs a JVM.
- **SQLGlot** has only a local `_unique_outputs` in
  `optimizer/eliminate_joins.py`.

### 2.5 Where keys could come from

- **Delta's protocol** has NOT NULL and CHECK constraints and no key or
  foreign-key metadata.
- **Unity Catalog** stores PRIMARY KEY, FOREIGN KEY and UNIQUE
  constraints as "informational only and aren't enforced"; `RELY` lets
  the optimiser trust them at the user's risk. Tables read by storage
  path have none.
- **ODCS** v3.2.0 (2026-09-08, Apache-2.0, a Linux Foundation project)
  has `primaryKey`, `unique`, `required` and, since v3.1.0,
  `relationships` of type `foreignKey`. It has no cardinality field.
  The older Data Contract Specification is deprecated in its favour.
- **Frictionless Table Schema** has the cleanest key model
  (`primaryKey`, `uniqueKeys`, `foreignKeys`) and little tooling for
  Spark. **Apache Ossie** (incubating, 0.3.0.dev0) is the only open
  format with an explicit cardinality, and is not stable. **DBML** has
  cardinality and is a diagram language.

ODCS is the right choice: it is the one maintained open standard with
keys and relationships that data teams already write, and
`datacontract-cli` can test the same file against the data (§4.3).

### 2.6 The opening that remains

The key propagation is not new. What no public tool found does:

1. check DataFrame-API code, which is what the users write, and
   `spark.sql` inside the same functions;
2. check joins against a declared list of relationships, not only
   against keys;
3. start from Delta logs on storage, where nothing is declared (§10);
4. report three verdicts with an oracle behind "proven" (§12).

The gap is narrow and may close: SQLFrame turns DataFrame code into
SQL, and the SQL checkers of §2.1 are built on SQLGlot too. §14 makes
that a kill criterion.

## 3. The user's view

One contract file, written by `dazsqlcheck init` and corrected by
hand. This example validates against the ODCS v3.2.0 JSON schema.

```yaml
apiVersion: v3.2.0
kind: DataContract
id: sales-lake
version: 1.0.0
status: active
servers:
  - server: lake
    type: azure
    format: delta
    location: abfss://sales@examplelake.dfs.core.windows.net/gold/{model}
schema:
  - name: customers
    physicalType: table
    properties:
      - name: customer_id
        physicalType: bigint
        required: true
        primaryKey: true
        primaryKeyPosition: 1
      - name: country
        physicalType: string
  - name: orders
    physicalType: table
    properties:
      - name: order_id
        physicalType: bigint
        required: true
        primaryKey: true
        primaryKeyPosition: 1
      - name: customer_id
        physicalType: bigint
        relationships:
          - type: foreignKey
            to: customers.customer_id
      - name: order_date
        physicalType: date
        required: true
      - name: amount
        physicalType: decimal(18,2)
        required: true
  - name: order_items
    physicalType: table
    properties:
      - name: order_id
        physicalType: bigint
        required: true
        primaryKey: true
        primaryKeyPosition: 1
        relationships:
          - type: foreignKey
            to: orders.order_id
      - name: line_no
        physicalType: int
        required: true
        primaryKey: true
        primaryKeyPosition: 2
      - name: qty
        physicalType: int
        required: true
```

The code imports only PySpark. Two parameters are bound by name; the
third and the result carry a tag.

```python
from typing import Annotated

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_revenue(
    orders: DataFrame,
    customers: DataFrame,
    items: Annotated[DataFrame, "table:order_items"],
    min_date: str = "2026-01-01",
) -> Annotated[DataFrame, "key:country"]:
    recent = orders.filter(F.col("order_date") >= min_date)
    joined = recent.join(items, "order_id")
    joined = joined.join(customers, "customer_id", "left")
    return joined.groupBy("country").agg(
        F.sum("amount").alias("revenue"),
        F.sum("qty").alias("units"),
    )
```

```text
$ dazsqlcheck check src/ --run
contract  contracts/sales.odcs.yaml: 3 tables, 3 keys, 2 relationships
          keys are declared, not enforced; last verified: never

src/jobs.py::build_revenue
  bound   orders <- orders (name), customers <- customers (name),
          items <- order_items (annotation)
  error   fan-out  jobs.py:17
          sum(amount) reads orders.amount, but the join at jobs.py:14
          repeats each orders row once per order_items row:
          order_items is unique on (order_id, line_no), joined on order_id
  proven  8 column references resolve
  proven  join jobs.py:14  orders 1:N order_items, declared
  proven  join jobs.py:15  orders N:1 customers, declared, no rows lost
  proven  sum(qty) reads each order_items row once
  proven  output key (country)

1 function, 1 error, 0 unknown
```

The prototype produced the fan-out finding and the output key for this
function, and no finding for the corrected one, which sums `qty` per
order before joining. The other lines and the layout are a sketch.

The usual way to run the same check is a test (D35), which prints the
same report when it fails:

```python
def test_build_revenue():
    dsc.check(build_revenue, contract, items="order_items").assert_ok()
```

## 4. The contract: a subset of ODCS

### 4.1 What is read

The loader accepts `apiVersion` v3.1.0 and v3.2.0, and several files.
It reads the fields below and ignores every other, so one file can
serve other tools.

- `schema[].name` and `physicalName`: the table's name.
- `properties[].name` and `physicalType`: a column and its exact Spark
  type, as `simpleString()` prints it: `bigint`, `decimal(18,2)`,
  `array<string>`.
- `required`: NOT NULL.
- `primaryKey` with `primaryKeyPosition`: a strict key, composite by
  position.
- `unique`: a single-column key, strict with `required` and lax without
  (§7.1).
- `relationships`: foreign keys. On a property, with `to`; on a schema
  object, with `from` and `to`, as arrays for composite keys. v0.1
  reads only the shorthand `table.column`.
- `servers[]` of type `azure`: `format: delta` and a `location`.
- `servers[]` of type `databricks`: `catalog` and `schema`, so that
  `spark.table("main.sales.orders")` binds.

### 4.2 Conventions where ODCS is silent

The v3.2.0 JSON schema accepts the first four; the two that add fields were
validated here.

- **A storage path per table.** ODCS ties no server to a schema object.
  `dazsqlcheck` uses `datacontract-cli`'s convention: `{model}` in
  the server's `location` stands for the table name. An object-level
  `customProperties` entry `location` overrides it. The path links
  `spark.read.load("abfss://...")` to a table.
- **A composite unique key that is not the primary key.** ODCS rejects
  `unique` on an object. Its own answer is a quality rule,
  `metric: duplicateValues` with `mustBe: 0` and
  `arguments.properties`, which `dazsqlcheck` reads as a key: strict
  if every column is `required`, lax otherwise.
- **Cardinality** is derived, never declared. A relationship's `to`
  columns must be a declared key of the target, or the contract is
  rejected; ODCS itself does not ask for this. The relationship is then
  many-to-one, or one-to-one when the `from` columns are a key too. A
  `cardinality` custom property, which ODCS's examples use, is read
  only to report a contradiction.
- **Optionality** is `required` on the `from` columns.
- **Several environments.** Development and production often hold the
  same tables under different storage accounts. ODCS allows several
  `servers`, and `location` on a table may be a list; a path that
  matches any of them binds to the same table. Not tried.

### 4.3 The internal model

Checks never see ODCS. The loader produces tables (columns, types,
nullability, keys with a strict flag, locations) and relationships.
Importers for Databricks `information_schema`, `CREATE TABLE`
statements and dbt manifests come later and produce the same model.

The loader is `dazsqlcheck`'s own, over `ruamel.yaml`. `datacontract-cli`
1.3.1 has 22 core requirements and its Unity, Spark and ADLS importers
bring no keys, so it is not a dependency. Its `test` command does check
primary keys, `unique`, `duplicateValues` rules and foreign keys on
data, so a user who wants the contract tested against the store can run
it on the same file.

## 5. Which functions are checked, and with which tables

A function is a **candidate** when it is listed in the project's
configuration, passed to `check()`, or has a parameter annotated with PySpark's
`DataFrame`. Since Stage 7 (2026-12-31) also when it returns one or takes a
`SparkSession`, because jobs that open their own tables have no such parameter. Candidates are found by parsing source, without importing
it. Imports are resolved, so a pandas or Polars `DataFrame` does not
count and `pyspark.sql.connect.dataframe.DataFrame` does.

Each DataFrame parameter is bound to a table by the first of:

1. an explicit mapping, in `check(fn, orders="orders")` or the
   configuration;
2. a tag, `Annotated[DataFrame, "table:orders"]`, which is standard
   library only and readable without importing the module;
3. a PySpark `DataFrame` annotation and a parameter name equal to a
   table name.

A tag that names no table in the contract is an error. A candidate with
an unbound DataFrame parameter, or a required non-table parameter with
no value, is reported as **not checked**, with the reason. A parameter
annotated `SparkSession` receives the stand-in session, and reads
inside the function by `spark.table()` or `spark.read.load()` are bound
through the contract's names and paths (§6.4).

The return annotation takes `"key:a,b"`, a key the result must have, or
`"table:name"`, a table of the contract whose columns, types and key
the result must match.

The mapping may be given as `tables={...}` instead of keywords, which a
parameter called `args`, `allow`, `returns` or `writes` needs.

Added on 2026-12-30, in Stage 2:

- `check()` also takes `"jobs:build_revenue"`, the form the configuration
  uses. Importing the function in the test needs every library its module
  imports, and §5.1 says that CI may lack one.
- An unannotated parameter called `spark` receives the session, because no
  annotation is required (§5.3).
- `returns=` and `writes=` were refused until Stage 5 built them (2026-12-31).

There is no decorator (D24). Checks run in CI and never in the job, so
production code has no reason to import `dazsqlcheck`. What a
decorator would carry lives in a test, which only CI runs:

```python
def test_build_revenue():
    report = dsc.check(
        build_revenue,
        contract,
        items="order_items",
        args={"min_date": "2026-01-01"},
        allow={"row-loss": "orders without a customer are excluded"},
    )
    report.assert_ok()
```

`check()` only returns a report. `assert_ok()` fails the test and prints
the findings. Under pytest, a report that is never asserted is itself a
failure, so that forgetting the last line cannot pass. A plugin installed
with the package does this (2026-12-30); reading `ok` or `findings` counts as
looking. When only warnings are left, `assert_ok()` passes and issues a Python
warning, which pytest shows: part of the function was not checked.

### 5.1 Entry points: tables read by other libraries

Production code often reads the store through an internal library that
calls Spark's Java classes and returns a lazy PySpark DataFrame. No path
or table name reaches PySpark, and the call needs a JVM. The user
therefore declares each such function as an **entry point** (D34):

```toml
[tool.dazsqlcheck.readers]
"acme.lake.read_table" = "{name}"
"acme.lake.Client.read" = "{name}"
"acme.lake.latest_orders" = "orders"
"acme.lake.read_dataset" = "tests.readers:resolve"
```

- The key is the function's or method's full import path.
- The value says which contract table a call returns: an argument by
  name, a fixed table, or a function in the tests that receives the
  call's arguments and returns a table name.
- Argument names come from the library's signature when it can be
  imported. When it cannot, `{0}` names an argument by position.
- The usual case is a library that takes its own table name. If that
  name is a plain identifier, it is the contract's table name and `"{name}"`
  is enough. Otherwise, as with `gold.orders`, the table keeps a short
  name and lists the internal one under `aliases`, a custom property:
  ODCS's `table.column` references and binding by parameter name both
  need a name without dots.
- The value, or what the function returns, may be a table's location instead
  of its name (2026-12-30). How a library gets from one to the other is not
  this package's concern.

Functions that write are declared under `[tool.dazsqlcheck.writers]` in the
same way (2026-12-30, from the case of §14). The DataFrame is the only one
among the call's arguments, the value names the target, and the write is an
output that can be read back, like `df.write`.

During a check each entry point is replaced by a stand-in that returns
the empty table from the contract. `spark.table`, `spark.read` and
Delta paths are built-in entry points. The rules:

- Replacement happens before the user's module is imported, so
  `from acme.lake import read_table` gets the stand-in too.
- The whole library module is replaced, not patched, so a private
  library need not be installed in CI. Anything else the job uses from
  that module must be declared, or the function is "not checked". Importing
  it is no use of it (changed on 2026-12-30: one import used to block every
  function of the module). Any operation on it is, even one the code catches.
- A call whose table is not in the contract is an error. A call that
  reaches `spark._jvm` undeclared is "not checked", and the report
  names the line and suggests the entry to add.
- The contract describes what the reader **returns**. If the library
  filters to the latest version of each row or adds columns, that
  result is its own table in the contract, with its own key.

A function that takes DataFrames as arguments needs none of this, and
stays the recommended style.

Measured on 2026-12-29 with sqlframe 4.13.4 and no JVM: a job that
imports `read_table` and a `Client` class from a library which itself
fails to import was traced through hand-written stand-ins. The join and
aggregate came back as a plan, and a misspelled column was caught.

Built in Stage 2 (2026-12-30). The part of a path that starts with a capital
is a class, and what stands before it is the module. The library's own
signature is looked up only when a value names an argument that needs it.

### 5.2 Function signatures and chains

The maintainer's ideal is SQL schema inference over Python functions
(D36). A test states the signature; an input is a contract table or
another function:

```python
def test_per_customer():
    dsc.check(per_customer, contract,
              orders="orders", returns="customer_totals").assert_ok()

def test_by_country():
    dsc.check(by_country, contract,
              totals=per_customer, customers="customers",
              returns="country_revenue").assert_ok()
```

- **`returns` names a schema in the contract**, stored in Azure or not.
  A result that is never stored is marked `physicalType: function`, so
  `init` does not look for it.
- **Declared output wins.** When `per_customer` has a declared `returns`,
  `by_country` is checked against that declaration, not against what
  `per_customer` does today. Each function is then checked alone, and
  an error is reported where it is made. Without a declaration, the
  inferred schema is passed on.
- **What must match:** every declared column is present, its type is
  equal, and the declared key is proven. An extra column is a warning. A
  type or key that cannot be inferred is "unknown", never a match.
- **Writing X.** `dazsqlcheck infer jobs:per_customer -c FILE` prints the
  inferred schema as ODCS for the user to review and commit.
- A cycle between functions is an error.

Built in Stage 5 (2026-12-31), with these additions:

- The declaration that counts in a chain is the one in the function's annotation,
  `"table:name"`. What another test passes as `returns` is not visible here.
- Without one, the DataFrame itself is passed on, so its columns still belong to
  their tables and relationships apply. The earlier function's findings are left to its
  own check, and the report says so. A mistake that stops it is an error here.
- The earlier function gets its tables by annotation or name only. It cannot name
  another function, so there is no cycle to look for.
- A column that the contract says is never NULL, and may be here, is `unknown`: the next
  function would rely on it. So is a type that is not known. Neither fails the test.
- A write to a table of the contract is compared with it, under any name or path it has.
  A narrower type is fine there, as Delta casts it. `INSERT INTO` and `insertInto` go by
  place. The key has to hold within what is written; whether it holds with
  the rows already there cannot be told. `MERGE` is not compared.
- A table with `physicalType: function` cannot be read by name or path.

Measured on 2026-12-29 (sqlframe 4.13.4, sqlglot 30.41.0, duckdb
2.0.1): two chained functions were traced, the second on the schema of
the first, and a misspelled column of the intermediate table was caught.
**Column names were right; types were not.** For a `decimal(18,2)`
column, against Spark's rules as known, not run here:

| Expression | Spark | SQLGlot | DuckDB |
| --- | --- | --- | --- |
| `sum(amount)` | `decimal(28,2)` | `decimal(18,2)` | `decimal(38,2)` |
| `avg(amount)` | `decimal(22,6)` | `double` | `double` |
| `count(*)` | `bigint` | `int` | `bigint` |

So neither library can supply X's types. `dazsqlcheck` needs its own
table of Spark's result types for casts, arithmetic, aggregates and
common functions, with real Spark as its oracle; anything outside it is
"unknown", and a `cast` in the code settles it.

Built as `results.py` (2026-12-31). The oracle is Spark 4.3, asked for over 1,000
expressions with ANSI mode and without. Where the two differ, as for a float plus an
integer or text next to a number, the type is unknown. `1.5` is a decimal in SQL and a
double in Python, so numbers that come from Python are marked. Of the 80 columns that the
jobs of `examples/retail` return, 78 have Spark's type and two are unknown.

### 5.3 What a function may look like

The function under test is ordinary PySpark. No type hint, base class or
import from this package is required, because the test says what each
argument is.

**Required:** it is defined at module level, so that the subprocess can
import it (§9.2), and it can be called with DataFrames, a session and
plain values.

| Shape | Checked |
| --- | --- |
| DataFrames in, DataFrame out | Fully. The recommended style |
| Session in, reads inside, DataFrame out | Fully, if reads resolve |
| Reads, joins and writes, returns nothing | Each write is an output |
| `MERGE`, in SQL or by `DeltaTable.merge()` | Fully (§6.4) |
| `spark.sql("...")` inside | Fully |
| `count()` or `collect()` in the middle | In part (§6.4) |
| Script code outside any function | No. Wrap it in a function |

So the query may sit anywhere inside the function, and the function need
not return the lazy table. Outputs are the returned DataFrame, or a
tuple or dict of them, and every write. Each is checked against
`returns`, or for writes against `writes={"<path or table>": "<table>"}`,
which defaults to the contract table at that path. Every join is
recorded when it is made, so one whose result is never used is still
checked. A function that produces no output and no join is an error, so
that a test cannot pass by checking nothing.

Measured on 2026-12-29 and 30, no JVM: the first four shapes gave a
plan, including a job that builds its own session and writes Delta; a
misspelled column in a function that only writes was caught; an unused
join was recorded. Stand-ins must be set on SQLFrame's base
`DuckDBDataFrame`, since `spark.table` returns a subclass of it.

## 6. Architecture

### 6.1 Pipeline

```text
contract (ODCS) --loader--> model ---------------+
source --parse--> candidates and bindings -------+
                                                 v
      trace, in a subprocess: SQLFrame session and a thin layer
                                                 v
        SQLGlot expression, each step stamped with its source line
                                                 v
                    plan IR, about 15 operators
                                                 v
        key propagation and join multiplicity (§7) --> findings
                                                 v
        optional: witness rows, run on DuckDB or on local Spark
```

Parsing source finds candidates and reads tags. It cannot produce a
plan: joins are built by helper functions, loops and conditionals, and
only running the code shows what was built. So the plan comes from
tracing: the function is called with lazy stand-ins for its DataFrames,
and what it returns holds the plan.

### 6.2 Tracing on SQLFrame: what the prototype measured

Fourteen small functions were written against PySpark only, in a module
that never imports the checker. A harness called
`sqlframe.activate("standalone")`, registered four tables by column
names and types, imported the module and called each function with
`spark.table(...)`. A 165-line prototype then propagated keys over the
resulting expression.

**Worked unchanged.**

- Nine functions returned a plan. `isinstance(df, DataFrame)` holds, and
  `Annotated` tags are readable with `typing.get_type_hints`.
- The plan is readable before execution: `df.expression` is a SQLGlot
  `Select` with one CTE per step. Nothing executes.
- `spark.sql` over a temp view of an input is inlined into the same
  plan.
- `df.columns` inside the function is answered from the plan, and names
  resolve case-insensitively.

**Found by the prototype.**

- An unknown column in the DataFrame API is silent when built, and
  `df.columns` returns the wrong name. SQLGlot's `qualify` with the
  schema then raises `Column 'amuont' could not be resolved`. In
  `spark.sql` the same error is raised at the call.
- A many-to-many join: neither side unique on `customer_id`, and no
  declared relationship.
- A join followed by `sum` of the "one" side: fan-out, through the
  DataFrame API and through `spark.sql`.
- `groupBy` then join: key `order_id` proven, no finding.
- `row_number() == 1` over a window: key `customer_id`, but only after
  normalising, because SQLFrame emits `Anonymous(ROW_NUMBER)` and not
  SQLGlot's `RowNumber`. `dropDuplicates(subset)` is emitted as the same
  filter, so one rule covers both.

**Failed or misled.**

- `count`, `collect`, `toPandas`, `show` and `isEmpty` raise
  `RuntimeError` or `ValueError: Connection not set`. `df.write` and
  `df.schema` raise `NotImplementedError`.
- `spark.read.format("delta").load("abfss://...")` raises `Unsupported
  format: delta`.
- `F.udf`, `F.pandas_udf`, `selectExpr`, `mapInPandas` and
  `applyInPandas` are missing in the standalone engine.
- `df.dtypes`, `df.rdd` and any other unknown attribute return a
  `Column`, silently. The error comes later or never.
- An ambiguous column after a join: `select("customer_id")` takes the
  left side. Spark raises an error.
- With real PySpark installed as well, tracing works only if activation
  precedes the import of the user's module. Otherwise:
  `ModuleNotFoundError: pyspark.sql.connect`.

**Source lines.** A wrapper that stamps `file:line` on the `Join`,
`Where` and `Group` nodes' `meta` survives SQLFrame's copies and
`qualify`. A round trip through SQL text loses it.

A second pass patched the standalone classes in about 40 lines: `load`
mapped a storage path to a contract table and rejected unknown paths;
`count` returned a marker and was recorded; `write` recorded and did
nothing; `F.udf` built an opaque function call; attribute access
accepted only real columns. All five worked.

So SQLFrame carries the PySpark API, and `dazsqlcheck` needs a thin
layer of its own over it. The layer exists for coverage and, more, for
strictness: an unknown attribute that becomes a column and an
ambiguous name that resolves quietly would each turn a mistake into a
silent pass.

### 6.3 Alternatives

- **SQLFrame with a thin layer.** Measured above. About 19,000 lines of
  API surface come for free. Its translation is not Spark's analyser.
  Chosen for v0.1.
- **Our own recording DataFrame.** Not prototyped. It would mean
  writing that API surface again. Rejected.
- **Real Spark's analysed plan over empty tables.** Read and run by a
  research pass on PySpark 4.3.0:
  `df._jdf.queryExecution().analyzed()` is reachable, with exact name
  resolution, coercion casts, attribute identities and Catalyst's
  `distinctKeys`. It needs a JVM and seconds of start-up, and
  Databricks Connect users have no local JVM. An optional second front
  end and a test oracle (§12), not the default.
- **Spark Connect plan protos, built client-side.** Measured with
  pyspark-client 4.3.0 against a dead endpoint: joins, filters,
  aggregates and windows build a proto offline once three private
  attributes are preset. Columns stay unresolved, `df.columns` and
  `df.schema` call the server, and `spark.sql` sends an eager RPC and
  hangs. Rejected for now: it needs an analyser of our own and rests on
  private attributes. A stand-in Connect server is a later option.

The plan IR (§6.6) keeps the third and fourth routes open.

### 6.4 The thin layer

- **Reads.** `spark.table(name)`, `spark.read.table`, `spark.read.load`
  and `.format("delta").load(path)` return the contract's table. A name
  or path not in the contract is a finding.
- **Introspection.** `columns`, `schema` and `dtypes` are answered from
  the plan, with declared types for base columns and "unknown" for
  expressions whose type is not derived.
- **Writes** are recorded with the plan written, and not performed. A
  write to a path or table of the contract is checked like a return
  tagged with that table (§5).
- **Merges** (2026-12-30: a job with one could not pass). The condition is a
  join of target and source, and has to follow a relationship. A clause is a
  select over the rows it is for: an insert cannot use the target, a clause for
  rows not in the source cannot use the source. `UPDATE SET *` and `INSERT *`
  need every column of the target in the source, unless the schema may evolve.
  If only the cluster's settings turn evolution on, that is a false alarm;
  `withSchemaEvolution()` or `spark.conf.set` in the code is seen. A merge that
  is never executed does nothing, and is `not-checked`. After an evolution the
  target is still read with its columns in the contract. Not checked: the types
  of what is written (Stage 5), and whether several source rows meet one row of
  the target, which Delta refuses when it runs (Stage 4). `DeltaTable.update`
  and `.delete`, SQL `UPDATE` and `DELETE`, and `df.mergeInto` are
  `not-checked`.
- **Actions.** `count`, `collect`, `toPandas`, `first`, `isEmpty` need
  data. In v0.1 they are recorded and return a configured stand-in
  value. Findings on the path taken are still reported, but the
  function can no longer be "proven": other branches were not seen. A
  later stage runs them on generated tables (§9.3).
- **UDFs** are opaque calls. Their declared return type is trusted and
  nothing else: a UDF's output is never part of a key. `mapInPandas`
  and `applyInPandas` make the whole result unknown, with the declared
  schema.
  Changed on 2026-12-30, in Stage 2: the values are fixed, not configured.
  `count()` is 1, and `collect()` and `first()` give one row of NULLs. Nobody
  has asked for others yet.
- **Strictness.** Unknown attributes and unsupported methods raise.
  Ambiguous column references are an error, as in Spark. SQLFrame's
  function nodes are normalised in the tree, not through text.
- **Source lines** are stamped on each step.

Built in Stage 2 (2026-12-30), on SQLFrame's standalone session, which needs
no DuckDB. Tracing stops at the first unknown or ambiguous column, as Spark
would. What SQLFrame 4.13.5 does otherwise than Spark, and the layer corrects:

- a column named like a DataFrame's alias is replaced by an internal name;
- after a join of two DataFrames made from one, `df["x"]` of any third is taken
  for the left one's, so a wrong join could look declared;
- an expression without an alias is not named as Spark names it,
  `sum(amount)`; a column so named cannot be renamed, silently;
- `o.*` gives every column of a join, not those of `o`; `struct.*` and
  `o.struct.field` fail; a pivot loses a computed group; `"2025"` is taken for
  a number, not for a column;
- `o.*` quotes a name with a space twice, and a filter cannot use a column that
  the `select` before it dropped;
- one Column object used twice after a join fails;
- an alias fails on a query with a `WITH`, and the `d` of `d.x` is dropped if a
  step of the query is called `d`, so x could come from another input.

### 6.5 Consent to run code

Tracing imports the user's module and calls the function. Module-level
code runs. Inside the function Spark reads and writes are stand-ins,
but anything else, an HTTP call or a file write, really happens.

- `list` only parses: it shows candidates and bindings. Without consent
  `check` stops with status 2 and says so (2026-12-31), because a run that
  checked nothing would look like a pass.
- Consent is `--run`, or `run = true` under `[tool.dazsqlcheck]` in
  the project's `pyproject.toml`, where it is committed and reviewed.
- Under pytest, tracing is always on: pytest already imports and runs
  the project's code.

Tracing runs in a fresh subprocess, with activation before any import
of user code, as measured.

### 6.6 The plan IR

Rules are written over a small relational IR of `dazsqlcheck`'s own:
scan, filter, project, join, aggregate, distinct, set operation,
window, generate, sort and limit, opaque. Columns have identities, not
only names. A lowering pass builds it from the qualified SQLGlot
expression. The IR keeps the rules and their tests independent of
SQLFrame and SQLGlot versions, and lets a Spark front end be added.

Changed on 2026-12-30, in Stage 3: there is no tree. Each step is read once, so
a rule is a function from what is known of its inputs to what is known of its
result (`keys.py`), and reading a step calls them in order (`plan.py`). The
rules still know nothing of SQL.

## 7. Key propagation

### 7.1 What is tracked

For every relation in the plan:

- **Keys**, each a set of columns marked strict or lax. A **strict**
  key has no two rows that agree on it, counting NULL as equal to NULL;
  this is what `groupBy` and `distinct` produce. A **lax** key has no
  two rows that agree on it with every value non-NULL; this is SQL's
  UNIQUE. A lax key whose columns are all NOT NULL is strict.
- **NOT NULL columns**, **constant columns** and **equal columns**.
- **Which rows each value comes from.** Every table, group, DISTINCT, union
  and exploded list gives each of its rows a hidden name, which is a column
  with a key of its own, and each column knows the names behind it. The keys
  then say whether a row is still there once. A table with no declared key has
  names too, so its sums are protected. (2026-12-31: instead of a *repeated*
  and a *dropped* flag per instance, which would have called
  `sum(line.qty * product.price)` wrong, as `products` rows do repeat. It
  needs no rules beyond those for keys. *Dropped* is not tracked.)

The split into strict and lax is Paulley's; the hidden names do the work of
CockroachDB's join multiplicity (§2.4).

### 7.2 Rules

A rule that cannot be applied yields no key and "unknown", never a
guess. Where a rule below speaks of instances and flags, read the hidden
names of §7.1.

Built in Stage 3 (2026-12-30), with these differences. `row_number()`
gives a strict key, the partition and the number, so a filter on `= 1` needs no
rule of its own. In a left join to a unique left side the right keys do
survive, lax: rows without a partner are NULL there. `intersectAll` and
`exceptAll` keep the first input's keys, being some of its rows. `UNION`
without `ALL` has all its columns as a key. An equality counts if both columns
have one type, are both integers, or are one column of the contract; so does
one with a constant of the column's type. Since Stage 4 (2026-12-31) a column
of type `int`, `smallint`, `tinyint` or `date` that a join compares with
something computed counts for its own side's keys, as Spark compares it value
by value. A union keeps, for each column, whether its rows are there once.

- **Scan.** Declared keys; NOT NULL from `required`. A new instance
  with neither flag.
- **`filter`.** Keys are kept. `c = literal` removes `c` from every
  key; a key reduced to nothing means at most one row. `a = b` lets
  either column stand for the other. A predicate that rejects NULL
  makes its columns NOT NULL. Instances become dropped.
- **`select`, `drop`, renames.** A key survives if each of its columns
  survives as a bare reference, renamed or not.
  `withColumn("k", expr)` replaces `k`, so keys that contain it are
  lost. There is no reasoning about injective functions.
- **Inner join on `=` of bare columns.** If the right side's join
  columns contain one of its keys, strict or lax, each left row matches
  at most one right row: the left keys survive and the left instances
  are not repeated. The same holds with the sides swapped. If neither
  side is unique, the keys are the unions of one key from each side,
  and both sides' instances are repeated. Joined columns become equal
  and NOT NULL. Both sides are dropped unless §7.3 proves every row
  matches.
- **Left outer join.** Left keys survive if the right side is unique on
  the ON columns. Right keys do not survive, because unmatched rows
  carry NULLs; unions of keys do, lax if either part is lax. Left
  instances are never dropped.
  Right columns become nullable. ON equalities are not facts about the
  result, and an ON condition on the left side alone filters nothing.
- **Full outer join.** Neither side's keys survive. A union of keys
  survives as strict only if one of its columns was NOT NULL before the
  join. All columns become nullable.
- **Semi and anti join.** Left keys. Never repeats; the left side is
  dropped.
- **Cross join.** Unions of keys. Both sides are repeated, unless the
  other has at most one row.
- **Join on `<=>`.** As `=`, but the unique side needs a strict key:
  NULL matches NULL, and a lax key allows many NULLs.
- **Join on an expression, a cast or an inequality.** Only bare-column
  equalities count; other conjuncts only drop rows. With no usable
  equality the join is treated as a cross join.
- **`groupBy(g).agg(...)`.** The grouping columns of the result are a
  strict key, and the result is a new instance. Its aggregates are
  checked first (§7.3). `rollup`, `cube` and grouping sets give no key.
- **`agg` with no `groupBy`.** At most one row.
- **`distinct`, `dropDuplicates()`.** All columns are a strict key;
  with a subset, the subset is. A new instance.
- **`union`, `unionByName`.** No keys, and unknown from there in v0.1.
- **`intersect`, `subtract`.** All columns are a key; for `subtract`
  the first input's keys survive as well. `intersectAll` and
  `exceptAll` are unknown in v0.1.
- **Window functions.** Rows are neither added nor removed, so keys and
  flags are kept. A filter `row_number() == 1` adds the partition
  columns as a strict key. `rank` and `dense_rank` do not: ties.
- **`explode`, lateral views.** Keys are lost and instances repeated.
- **`orderBy`, `limit`, `repartition`, `cache`, hints.** Kept.
  `limit(1)` means at most one row; `limit` and `sample` drop.
- **UDF column.** Never part of a key.
- **`mapInPandas`, `applyInPandas`.** No keys, and unknown from there.

Two null cases deserve a sentence each. An inner join on `=` to a
nullable unique column still matches each left row at most once: NULL
never equals anything, and among non-NULL values a lax key allows one
row. And `filter(col.isNotNull())` on every column of a lax key makes
it strict.

### 7.3 What is checked with the keys

- **Join multiplicity.** Each join is one-to-one, many-to-one,
  one-to-many or many-to-many, by which sides are unique on their join
  columns. Many-to-many is a finding.
- **Fan-out.** For an aggregate that is sensitive to duplicates, no two of
  the rows it adds up may have their value from the same rows. Rows that
  are added up have one value in each grouping or partition column. So
  `sum(qty * price)` over lines and products passes, and `sum(price)`
  does not. (2026-12-31: before, no row read might be repeated.) A total
  over a window comes from its partition's values, so adding it up again
  counts it once per row.
  Sensitive: `sum`, `count(col)`, `avg`, variances, `collect_list`, and
  any aggregate not known to be safe. Safe: `min`, `max`, `first`,
  `last`, `collect_set`, bitwise aggregates and every DISTINCT
  aggregate, which is Spark's own list in `EliminateDistinct`, plus
  `bool_and` and `bool_or`. The chasm trap, two one-to-many joins from one
  parent, needs no rule of its own: each child is repeated by the
  other.
- **Relationships.** The base columns behind a join's equalities must
  be the full column pairs of one declared relationship, in either
  direction.
- **Row loss.** An inner join from child to parent keeps every child
  row only if all its conditions are the equalities of one
  relationship, the child's columns are NOT NULL, the parent instance
  is not dropped, and the foreign key holds in the data. A nullable
  column makes the loss certain for NULL rows, and is a warning.
  Orphans are possible wherever keys are unenforced, and are a note (not
  built: every join would have one). A left join followed by a filter that rejects NULL on the right side
  has become an inner join, and is a warning.
- **Join types.** `string = bigint` between two base columns is an error, because
  Spark would cast and match silently. Built in Stage 5 (2026-12-31), for text against
  anything else only: a decimal equals an integer exactly. It can be allowed by join.
- **Merges** (2026-12-31). If a clause changes matched rows, a target row may
  meet one source row at most, or Delta stops with an error. A lone
  `WHEN MATCHED THEN DELETE` may meet several.
- **Output.** A declared output key must be derived; a declared output
  table must match in columns and types.

### 7.4 Three verdicts

- **Proven:** derived by the rules. It holds for every dataset that
  satisfies the contract.
- **Violated:** some dataset that satisfies the contract breaks it.
  Either the plan cannot resolve (an unknown column), or a **witness**
  shows it: the smallest tables that satisfy the contract and repeat a
  row, two rows a side, run through the plan. The report prints them.
- **Unknown:** neither. The report names the operator that stopped the
  proof.

A join or an aggregate that is not proven is an error whether or not a
witness exists, because the remedy is the same: change the code,
declare the missing key, or suppress the finding with a reason. So
unknown never passes by default. Witnesses are conjecture: the
prototype ran traced plans on DuckDB through SQLGlot's transpiler, but
generated no witness.

Every "proven" is relative to the contract. The report lists the keys
it used and says when `verify` last tested them on data, if ever, and
whether a key, relationship or required column has changed since.

### 7.5 Soundness notes

- **Identities, not names.** After a join two columns share a name, and
  `withColumn` reuses one. The IR's column identities settle both.
- **SQLFrame's translation is trusted, and it is not Spark.** A wrong
  translation gives a wrong verdict. §12 tests it against real Spark.
- **Type coercion.** Spark inserts casts that SQLFrame does not show. A
  join of `int` to `bigint` is safe; `string` to a number is not
  injective ('1' and '01'). Only same-family base columns count as
  equalities.
- **Non-determinism.** Columns from `rand`, `uuid`,
  `monotonically_increasing_id` or a UDF are never constants, equal to
  anything, or in a key.
- **Floats and collations.** Uniqueness is relative to an equality. A
  key on `float` or `double` (NaN, -0.0), or on a string with a
  non-default collation, is accepted from the contract with a warning.
- **Case.** Spark resolves names case-insensitively by default; so does
  the layer (measured).
- **Outer joins.** Conditions in ON are not conditions on the result.
  Only the join's own conditions decide uniqueness of the null-supplying
  side.
- **Bounded work.** Unions of keys can multiply. At most 64 minimal
  keys are kept per relation; dropping a key loses proofs, never
  soundness.
- **Rules of our own.** `dropDuplicates(subset)` as a key, and anything
  later for tagged unions or `posexplode`, come from no source read.
  They get their own oracle cases.

## 8. Findings

Errors:

- `unknown-column`, `unknown-table`: a reference resolves to nothing in
  the contract or the plan.
- `ambiguous-column`: a name matches both sides of a join.
- `join-type`: a base column of text is joined with one of another type.
- `many-to-many`: neither side of a join is proven unique on its join
  columns. A join has one finding: one that is undeclared as well is reported
  here, and says so (2026-12-31). A reason to allow it has to answer the worse
  problem, and a join allowed as undeclared fails again if it starts to repeat
  rows of both sides.
- `fan-out`: a duplicate-sensitive aggregate may count a value twice.
- `repeated-source`: several source rows of a `MERGE` may match one target row.
- `output-key`, `output-schema`: a declared output key is not proven,
  or declared columns differ. The key is declared by `check(key=...)` or on
  the function, as `-> Annotated[DataFrame, "key:a, b"]` (2026-12-31). No two
  rows may agree on it, counting NULL as a value.
- `undeclared-join`: a join's equalities follow no declared relationship, or
  only part of a composite one. A warning until 2026-12-30: Stage 2 has to fail
  on it, and nothing unproven may pass (D13). Since 2026-12-30 a join is also
  accepted if it compares the same columns of one table and each side has one
  row per value of them, by a GROUP BY: it repeats no row. Since Stage 3, the
  same day, one side is enough and any key will do: a group joined back to its
  source, the first row of each, the table's own key. A join without an
  equality is accepted if one side has at most one row.
- `not-checked`: the function could not be bound or traced, or produced
  nothing to check. Also an error since 2026-12-30, for `check()`: a test that
  checks nothing must not pass. For candidates that the command line finds by
  itself it stays a warning.

Warnings:

- `row-loss`: an inner join on a nullable foreign key, or a left join
  undone by a filter.
- `unknown`: an opaque step, a `union` or an unsupported method stopped
  a proof that no later check needed.
- `action`: the function called an action and got a made-up value.
- `unused-allow`: a suppression matched nothing.

Notes: `bound-by-name`, `orphans-possible`, `write`, `action`.

Exit status is 1 with any error, 2 for a bad contract or usage, or if no
function was found, else 0.
`--strict` turns warnings into errors. Output is text or `--format
json`.

## 9. Interfaces

### 9.1 Command line

```text
dazsqlcheck init PATH [NAME=PATH ...] -o contracts/sales.odcs.yaml
dazsqlcheck init --diff -o contracts/sales.odcs.yaml   # compare with the store
dazsqlcheck verify -c contracts/sales.odcs.yaml        # test declared keys on the data
dazsqlcheck list src/             # candidates and bindings, parse only
dazsqlcheck check src/ --run      # trace and check
dazsqlcheck explain src/jobs.py::build_revenue --run   # grain after each step
```

`init` takes one or more full `abfss://` table paths. A table is named
after the last folder of its path unless `NAME=` says otherwise. Each
full path is stored on its table (§4.2). From Python, `init_contract()` also
takes a map of names to paths. Naming a file that exists adds
or refreshes those tables and leaves the rest alone.

```toml
[tool.dazsqlcheck]
contract = "contracts/sales.odcs.yaml"
baseline = "contracts/known.json"
paths = ["src"]
run = true

[tool.dazsqlcheck.functions."jobs:build_revenue"]
tables = { items = "order_items" }
args = { min_date = "2026-01-01" }
allow = { row-loss = "orders without a customer are excluded on purpose" }
```

Built in Stage 7 (2026-12-31), with these decisions:

- One contract file, not several (Q8), and binding by name cannot be turned off
  (Q4). Nobody has needed either yet, and both can be added.
- A function's options are those of `check()`. They count on the command line
  only: a test says everything itself. An unknown setting is an error.
- The command line takes files, folders, `FILE::FUNCTION` and
  `MODULE:FUNCTION`. A file's module starts above its outermost package; `src` is
  never part of it. Each function is imported with its own folder first.
- Functions are checked several at a time. The 20 of `examples/retail` take 3
  seconds on a laptop.
- `explain` prints each call on a DataFrame with up to two keys of its result.

### 9.2 Python

```python
import dazsqlcheck as dsc

contract = dsc.load_contract("contracts/sales.odcs.yaml")
report = dsc.check(build_revenue, contract, items="order_items")
report.ok            # False
report.findings      # rule, severity, file, line, message, reason
report.proven        # what was shown to hold
```

Calling `check()` is consent. It still traces in a subprocess, which
imports the function again by module and qualified name, because the
caller's copy is bound to real PySpark (§6.2). So it takes module-level
functions only.

The contract can be edited in code as well as by hand:

```python
contract = dsc.load_contract("contracts/sales.odcs.yaml")
contract.set_key("customers", "customer_id")
contract.set_key("order_items", "order_id", "line_no")
contract.relate("orders.customer_id", "customers.customer_id")
contract.save()
```

`relate` raises if a column is missing, the types differ or the target
is not a key. Types differ when they are of different families: an `int`
may refer to a `bigint`, a `string` may not (2026-12-30). Saving keeps comments, order and unknown fields, so hand
edits and code edits mix. That needs `ruamel.yaml`; PyYAML drops
comments. Measured on 2026-12-30: three local Delta tables became one
file, a scripted edit added keys and relationships and changed nothing
else, comment included, and the result validates against the v3.2.0
schema. The `Contract` class was built in Stage 1. A primary key is strict
(§7.1) even where `required` is not written.

### 9.3 pytest

Tests call `check()` (§5). That is the main interface (D35), needs no
special pytest run, and sits beside the project's other tests. The two
additions below come after 0.1.0.

The plugin turns each checkable candidate into a test item, named
`src/jobs.py::dazsqlcheck::build_revenue`, that fails on errors. CI
is where checks belong; a pre-commit hook is optional; production jobs
run no checks.

A fixture supplies small generated tables for business assertions,
which no static check covers:

```python
def test_revenue_total(sqlcheck):
    t = sqlcheck.tables(seed=1, hostile=True)
    out = build_revenue(t["orders"], t["customers"], t["order_items"])
    kept = t["orders"].filter(F.col("order_date") >= "2026-01-01")
    assert total(out, "revenue") == total(kept, "amount")
```

The tables satisfy the contract's keys. `hostile=True` adds what the
contract allows and code forgets: orphans, NULL foreign keys, repeated
non-key values, and values either side of each constant the function
filters on. On the function of §3 this test would fail twice over:
orders with two items count twice, and orders with none vanish.
`dazdiff` is the candidate for comparing expected and actual tables.

The engine follows from §6.2. SQLFrame replaces `pyspark` for the
whole process, so a test module that imported real PySpark cannot be
handed SQLFrame DataFrames. By default (D31) the plugin activates
SQLFrame's DuckDB engine before collection, so the run needs no JVM. It
is therefore a pytest run of its own, separate from tests that import
real PySpark. `--sqlcheck-engine=spark` builds the tables on the
project's own `spark` session instead, with a JVM. That run is optional.
Real Spark stays the reference, because DuckDB differs on casts, NULL
ordering, timestamps and integer division.

### 9.4 Suppression

A finding is allowed by rule name with a reason: in `check()`, in the
configuration, or on the line, as
`# dazsqlcheck: allow[many-to-many] one row per pair is intended`.
A reason is required. `check(allow=...)` was built in Stage 2, for
`undeclared-join`, `action` and `unknown` only (2026-12-30): the other rules of
that stage stop the trace, so allowing one would pass code that was never seen.
Stage 4 added `many-to-many`, `fan-out`, `row-loss` and `repeated-source`, each by
join or by sum too: `{"fan-out": {"sum(amount)": "reason"}}`. A
reason for the rule covers all its findings in the function. An undeclared
join may be named instead, by the columns the report prints:
`{"undeclared-join": {"a.x = b.y": "reason"}}`. All of its equalities have to
match, so losing one of them is reported again (2026-12-30, after §14 showed
that a rule-wide reason hid four mistakes). An allowance that matches nothing
is reported, so none outlives its cause. `--baseline` records today's findings for a
codebase adopting the tool, and later runs fail only on new ones.

Built in Stage 7 (2026-12-31). A comment stands on the line of the finding, or alone
above it, and holds in tests as well. It can allow only what `allow` can. The
command line reports a comment that allowed nothing in a function that was checked;
a test does not, because one call may not reach the line. A baseline holds the
function, the rule, what the finding is about and how often, and no line numbers, so
that it survives edits. `--update-baseline` writes it, and leaves out what is gone.

### 9.5 Later: the contract inside PySpark code

Not in v0.1 (D30). Until then joins are written by hand and checked
against the contract, and the job needs nothing from this package.

The same file can supply join conditions to the job, so that a
relationship is written once (D30). Reading and joining stay plain
PySpark (D32): the package never opens a table for the job and never
wraps a DataFrame. This API is conjecture; the prototype did not try it.

```python
lake = dsc.load_contract("contracts/sales.odcs.yaml")

orders = spark.read.format("delta").load(orders_path)
customers = spark.read.format("delta").load(customers_path)
joined = orders.join(customers, lake.on("orders.customer_id"), "left")
```

- `on` names the relationship by its foreign key column, because two
  tables can be related twice, as with a billing and a shipping
  customer. An undeclared relationship raises.
- When both sides use the same column names it returns that list of
  names, here `["customer_id"]`, which `DataFrame.join` accepts.
- When the names differ, a condition needs the two DataFrames:
  `lake.on("orders.bill_to", orders, customers)` returns a `Column`.
  Without them it raises and says so.

Joins written by hand are checked as before; `on` is optional. It does
not replace the check: the columns are right, but an input may already
have been repeated by an earlier join, and a later `sum` may still count
a row twice. A wrong relationship in the contract would mislead the job
and the check alike, which is what `verify` (§10) is for.

The cost is a production dependency, on a small install with a YAML reader
only, and the contract file must ship with the job. Code that does not use
`on` has neither.

## 10. `init`

`init` writes the first contract from the store, so that the user edits
a draft and does not start from an empty file. A developer with access
to the store runs it; CI never does (D33). By default it reads the
Delta logs and no rows: steps 1, 2 and 5, with the candidates of step 2
written as YAML comments for the user to complete by hand. `--test-keys`
adds steps 3 and 4, which scan data.

Changed on 2026-12-30, in Stage 1: the candidates are printed as calls to
`set_key` and `relate`, not written as YAML comments. A comment would stay in
the file after it was acted on, and the calls can be pasted and run. A key is
suggested whether or not its column is NOT NULL, because most Delta tables
leave every column nullable.

1. **Schema from Delta logs**, through `deltalake` (delta-rs), with no
   Spark. A research pass ran deltalake 1.7.0 locally:
   `DeltaTable(path).schema().to_json()` was byte-identical to the
   log's `schemaString`, which is Spark's schema JSON, and it gave
   nullability and partition columns. This was not tried against
   `abfss://`; delta-rs documents it, with `azure_use_azure_cli` among
   its storage options. `dazapiz` 0.1.0 documents DuckDB secrets from a
   credential, which serves step 3; it does not mention delta-rs
   (§16).
2. **Candidates by name.** Keys: NOT NULL columns named `id`,
   `<table>_id`, `*_key`. Relationships: a column named like another
   table's candidate key, with a compatible type.
3. **Tests on data**, with delta-rs's own query engine: duplicates and NULLs per
   candidate key, orphans per candidate relationship. A full scan of
   the key columns by default. `--sample` is cheaper and can refute a
   key but never support it, and the output says so.
4. **Confirmation.** A table of candidates with their evidence; the
   user accepts or rejects each. Nothing is declared unseen. Without a
   terminal nothing is declared, and the calls are printed. A refuted key
   is not offered; a relationship with orphans is, unless every row is one.
5. **The ODCS file**, in the form of §3.

Changed on 2026-12-31, in Stage 6: no DuckDB. Its Delta extension is a
download, and deltalake already brings an engine (DataFusion). On tables
written by Spark 4.3 it left out rows under a deletion vector, followed a
renamed column under column mapping, and grouped NaN and -0.0 as Spark does.
Testing 20 million rows with a key and a relationship took 2 seconds and
under 1 GB on a laptop. Memory grows with the number of distinct keys.

**From an entry point.** Where tables are known by internal name and
not by path, `init orders customers=gold.customers-v2 --reader
acme.lake.read_table` calls the real library in the developer's own Spark
session and copies
`df.schema`, which reads no rows. It records what the reader returns,
including columns the library adds, so it is the better source whenever
§5.1 applies. It needs Spark and access, which a developer has and CI
does not. Tried on 2026-12-31 with Spark 4.3 and a made-up library over local
Delta tables. A parameter that wants a `SparkSession` is given one. The
library's own name is kept under `aliases`, or as the location if it is one.
A table without a location cannot be tested by `verify`.

Run again later, `init` updates new, changed and removed columns and
leaves hand edits alone. A key or relationship whose column has gone is an
error, and nothing is written. `required` is added when the store says NOT
NULL and never removed, since a person may have added it. `init --diff` only compares, and
exits non-zero on a difference. It needs the store, so it belongs in a
scheduled job with access or on a developer's machine: CI cannot see
that the committed contract has gone stale. With no tables named, both take
those of the contract.

`verify` repeats step 3 for the declared keys and relationships. Decided on
2026-12-31:

- It also counts NULLs in columns that only the contract calls `required`,
  because the checks rely on those too. Delta enforces its own.
- If everything holds, it records the date in a contract-level custom
  property, `dazsqlcheckVerified`, with a short digest of what was declared.
  A key added later would otherwise pass as tested. A failure, a table that
  cannot be read or a sample records nothing.
- Orphans fail it, although no check relies on their absence (§7.3): the
  relationship does not hold. `--allow-orphans` accepts them, unless no row
  has a match, which means that the relationship is wrong.
- A table with several locations is read at the first, and the output says
  so. `NAME=PATH` names another.
- What a function returns is not stored, so it is not tested.

## 11. Dependencies and licences

| Install | Adds | Licence |
| --- | --- | --- |
| `dazsqlcheck` | sqlglot, sqlframe, ruamel.yaml | MIT, MIT, MIT |
| `dazsqlcheck[data]` | duckdb (witnesses, fixtures) | MIT |
| `dazsqlcheck[init]` | deltalake | Apache-2.0 |

It is a development dependency: nothing is installed where the job runs.
pytest and PySpark are the user's own. Nothing is vendored.

SQLFrame is the dependency to watch: 159 releases since May 2024, and
it pins `sqlglot>=30.2.0,<30.42`. `dazsqlcheck` pins a tested range
of SQLFrame, takes SQLGlot through it, and runs its corpus weekly
against the newest release.

## 12. Testing

### 12.1 What the prototype's oracle showed

Each traced plan was transpiled to DuckDB and run on 200 random
datasets that satisfied the declared keys, with NULL and orphan foreign
keys. Every key the prototype claimed, ten across nine plans, was
tested for duplicates: 2,000 checks, no violation. Then one rule was
broken on purpose, keeping the right side's keys through a left join.
The oracle caught it in 9 of 200 datasets. So the oracle has teeth, and
uniform random data is a weak way to use them.

### 12.2 Oracles

The portfolio's standard asks for oracles, not coverage. Six:

1. **A reference interpreter.** A few hundred lines that evaluate the
   IR on lists of tuples, with bags and three-valued logic. Hypothesis
   generates a contract, data that satisfies it over a tiny domain with
   NULL, and a random plan (seeded `random` instead, 2026-12-30: it finds
   every wrong rule, and is no dependency). Every "proven" must hold: keys have no
   duplicates, unrepeated instances appear once, undropped instances
   appear. This is CockroachDB's `func_dep_rand_test` method.
2. **Mutants of the rules.** Each rule has a deliberately unsound
   variant, and the suite must fail for each. Data is biased to the
   hostile cases of §9.3.
3. **Witnesses check themselves.** A "violated" verdict's witness is
   validated against the contract by code that shares nothing with the
   generator, then run; the violation must appear.
4. **Real Spark**, in a CI job with a JVM. A corpus of PySpark
   functions runs on local Spark and on the traced plan in DuckDB over
   the same data; results must agree. Spark's analysis errors must
   match `unknown-column` and `ambiguous-column`. A key that
   Catalyst's `distinctKeys` derives and this does not is reviewed: a
   missing rule, or a difference in translation.
   Built on 2026-12-31 as `tests/compare_spark.py`, simpler in two ways. The
   traced SQL runs on Spark too, not DuckDB, because a second engine would add
   its own differences. `distinctKeys` is not read: Spark is told of no key, so
   it derives few, and a key that is missed costs a false alarm, not a false
   pass. Its first run found two mistakes. A new name was accepted in the
   `WHERE` of its own `SELECT`, and counts in a pivot were said to be never
   NULL. `MERGE` and writes are not compared, as Delta would be a download.
5. **Standards.** Every contract in the tests validates against the
   ODCS JSON schema. `init` is tested on logs written by delta-rs and
   on hand-written Spark-style logs.

6. **SQLite** (2026-12-30), for the reading of a plan into rules. Random
   DataFrame and SQL jobs are traced, and what is claimed has to hold for the
   rows that SQLite, which comes with Python, gives for the same SQL. It says
   nothing about whether SQLFrame's SQL means what Spark does: that is oracle 4.
   Since 2026-12-31 the same SQL runs with a column added for each row that a
   value is said to come from: the value has to depend on those rows alone, and
   be there once where that is claimed.

A corpus of seeded faults, each a known pattern (fan trap, chasm trap,
join on half a composite key, `<=>` on a nullable key), pins the
wording of findings.

### 12.3 A small local lake

The package's own tests build a small Delta lake in a temporary folder
with `deltalake`: the three tables of §3, a few rows each, with an order
without a customer, an orphan and an order with two lines. A script
builds it for each run, so no binary tables are committed. It needs no
Azure, emulator, Spark or JVM. It carries:

- `init`: Delta schema in, expected ODCS file out, including the type
  names (Delta logs say `long`, the contract says `bigint`);
- `init --diff`: a column added, removed or retyped in the lake;
- `init --test-keys` and `verify`: duplicates and orphans planted on
  purpose, which must be reported;
- the whole path: `init`, add the relationships, move the lake away,
  then `check` a good and a faulty function. Moving it proves that
  `check` never touches storage.

Measured on 2026-12-29 with deltalake 1.7.0: writing the three tables,
reading their schemas back and adding a column took 1.6 seconds and 10
kB. Types, nullability and the added column came back as written.

A local folder does not test `abfss://` or sign-in. That is a manual
run against real storage before a release. Tables written by Spark are
covered by the Spark-style logs of oracle 5.

## 13. Limits

- **Functions only.** Notebooks and scripts that build DataFrames at
  top level are not checked. Code must be importable.
- **One path.** Tracing sees the branches taken with the given
  arguments. A branch on an action is seen with a stand-in value.
- **Keys with a condition.** "Unique among current rows" of a history
  table cannot be declared. A join to such a table on its business key
  is reported; the user suppresses it.
- **`count(*)`** after a one-to-many join counts child rows. It is not
  flagged, because that is often intended.
- **Sums over a `union`** are checked for rows that a side repeats, not for
  rows that both sides have. `unpivot` is such a union.
- **A value shared out by hand**, as `amount / count(*) over (partition by
  order_id)`, is summed rightly and reported as counted twice.
- **Mixed sums**, as `sum(qty + shipping)`, pass if one part is there once.
- **`PIVOT` and `UNPIVOT` in SQL, right after the name of a table or `WITH` step**, are
  reported as an unknown column. After a subquery they are read, and so are the
  DataFrame's `pivot` and `unpivot`.
- **Expression types** come from a fixed list (§5.2). A join on an
  expression is not type-checked.
- **A sum of a column that is never NULL** is not known to be so itself.
- **CHECK constraints** and column statistics are not used.
- **Not covered:** streaming, the RDD API, pandas-on-Spark, Scala, SQL
  files outside Python.
- **The contract can be wrong.** A declared key the data breaks makes
  "proven" false. `verify` is the only defence, and someone has to run it.
  The report says when that was.

## 14. Risks and kill criteria

Thresholds are proposals for the trial after Stage 2 (§17) to confirm or
replace. K2 needs key tracking, so it is counted after Stage 4.

- **K1. Too little real code can be traced.** The trial traces the
  functions worth protecting in at least two real PySpark codebases. If
  fewer than half of their joins sit in functions that trace with at
  most a one-line binding each, stop or redesign around notebooks.
- **K2. Unknown is the usual answer.** On the same code, with a
  contract that `init` wrote and a person corrected, if more than three
  in ten joins end unknown or unproven for reasons other than a real
  defect, stop. The dbt figure of §2.1, 463 of 765, shows how bad it is
  when keys are missing; `init` exists to prevent that.
- **K3. Someone else closes the gap.** The trial rereads `grainlint` and
  `querygate-spark` and feeds them SQLFrame's SQL for the prototype's
  functions. If a maintained tool gives the same findings from
  DataFrame code, `dazsqlcheck` becomes a front end to it or is not
  built. This session could not run that trial (§18).
- **K4. SQLFrame is not faithful enough.** If the real-Spark oracle
  finds translation differences that change verdicts and cannot be
  fenced off as unknown, switch the front end to Spark's analysed plan
  and accept the JVM. That would break D31, so it is the maintainer's
  call.
- **K5. A proven claim is refuted.** A rule the oracle refutes is
  withdrawn to "unknown" the same day. If the inner and left join rules
  cannot be made sound, there is no product.
- **K6. Noise.** If trial users suppress more than one finding in five,
  the severities are wrong; fix them before adding features.

**A written case, 2026-12-30.** `examples/retail` has 18 jobs over 16 tables.
They were written before they were checked, and each ran on Spark 4.3 with
random data, so a finding on one is a false alarm or something that has to be
allowed. It says nothing about K1, because its author knew this package.

- At first 9 of 19 runs had no finding. Three jobs met defects: `alias.*` after
  a new column, `struct.*`, and a pivot. They are fixed, with Spark's own
  answers as the expected ones.
- Then 10 had none, 7 needed an undeclared join allowed, 1 an action, and 1
  used MERGE, which cannot be checked. Since joins of two groups are accepted
  (§8) it is 11 and 6, and with MERGE checked (§6.4) 12 and 6: every run
  passes. The contract had to say that `customer_summary` has customers' keys.
  With keys followed (Stage 3) it is 13 and 5.
- 8 of 25 joins, all correct, follow no declared relationship. Two compare a
  table's column with itself, after each side was grouped or ranked by it; two
  look up a rate by a computed day; one is a validity period; three compare
  visitors, similar names and an id from JSON. This is K6's noise.
- Of 26 planted mistakes 19 are found. Two are rows counted twice (Stage 4),
  one follows another declared relationship, and four are hidden because
  `allow` covered every join of a function. Joins are now allowed one by one,
  and of 27 mistakes 24 are found. With three in the MERGE it is 27 of
  30, and with one in a ranking 28 of 31. Since Stage 4 (2026-12-31) both double
  counts are found, one of them by the key its result should have, and with
  four more it is 34 of 35. With two in what is written it is 36 of 37 (Stage 5).
- Stage 4 found a mistake that nobody had planted: `vat_report` lost the orders
  of no customer to an inner join. No correct job had a false alarm. Three of the
  allowed joins turned out to be many-to-many, and are allowed as that.
- If CI lacks the library that opens tables, a module that also imported its
  write function could not be checked: 5 of 19 runs had no finding. With
  writers declared (§5.1) it is 9, against 10 with the library.

Other risks: SQLFrame's release pace (§11); `init` proposing keys that
hold today by accident; users reading "proven" as a statement about
data.

## 15. Decisions

**(M)** the maintainer raised or decided it. **(P)** proposed in
discussion, not objected to, not formally approved. **(C)** this RFC
adds or changes it; the maintainer may overturn any.

- **D1 (M).** The name is `dazsqlcheck`, which replaces
  `dazstorecheck` of the day before. It checks PySpark code, DataFrame
  API as well as SQL text, and not the stored data.
- **D2 (M).** Tables and relationships are declared by hand, once, in
  ODCS: columns and relationships.
- **D3 (M).** Two modes, pytest and validation of PySpark code;
  validation is the stronger.
- **D4 (M).** Minimal setup. The user decides where checks plug in.
  Annotations and tests are the means (D24).
- **D5 (M).** Inputs are lazy PySpark DataFrames.
- **D6 (M).** The aim is to catch wrong column names, wrong
  relationships and many-to-many joins as code changes.
- **D7 (P).** An internal model isolates checks from ODCS; Databricks
  and `CREATE TABLE` importers come later.
- **D8 (P).** `init` drafts the contract from Delta logs, proposes keys
  and relationships by name, tests them on data, and the user confirms.
- **D9 (P).** Binding precedence: explicit mapping, `Annotated` tag,
  annotation plus parameter name, else not checked (§5).
- **D10 (M).** Production code never imports the package in v0.1. The
  maintainer agreed on 2026-12-29 to drop the decorator proposed
  earlier.
- **D11 (P).** Parsing is the safe default; tracing is opt-in.
- **D12 (P).** Writes are recorded, not performed; actions need data;
  UDFs are trusted for their declared type only.
- **D13 (P).** Three verdicts; unknown never passes; declared keys are
  assumptions and reports say so.
- **D14 (P).** A pytest layer over the same engine, with generated
  hostile tables. CI is the place; no checks in production jobs.
- **D15 (P).** Reuse SQLGlot and SQLFrame; an optional run on local
  Spark.
- **D16 (C).** Target ODCS v3.2.0, not v3.1: it is the current release,
  and relationships are unchanged since v3.1.0 but for an optional
  `id`.
- **D17 (C).** Four conventions fill ODCS's gaps (§4.2): `{model}` in
  the location, `duplicateValues` rules as composite keys, relationship
  targets must be keys, cardinality is derived.
- **D18 (C).** The claim of novelty is narrowed to §2.6. The engine is
  still our own, because the SQL checkers are weeks old and take text;
  K3 revisits this.
- **D19 (C).** A thin strict layer over SQLFrame, and an IR of our own
  between it and the rules (§6.4, §6.6).
- **D20 (C).** Consent to run code is a flag, a committed setting, or
  running under pytest (§6.5).
- **D21 (C).** Tracing runs in a fresh subprocess, activated before
  user code is imported.
- **D22 (C).** Keys are strict or lax, and each value carries the rows it comes
  from (§7.1; until 2026-12-31, repeated and dropped flags per instance).
- **D23 (C).** An unproven join or aggregate is an error by default; a
  witness is evidence, not a precondition (§7.4).
- **D24 (M).** No decorator. Names, tags, configuration and tests carry
  what it would have (§5).
- **D25 (C).** Own YAML loader; no dependency on `datacontract-cli`,
  whose `test` stays usable on the same file.
- **D26 (C).** `count(*)` is not a fan-out finding.
- **D27 (C).** CockroachDB's and Materialize's sources are read for
  ideas only; no code or test is copied. Calcite, Spark and DataFusion
  are Apache-2.0.
- **D28 (C).** Python >= 3.11, the floor of deltalake and duckdb.
- **D29 (C).** The DuckDB engine of the pytest fixture needs a pytest
  run of its own (§9.3). An earlier draft made the project's Spark
  session the default; D31 reverses that.
- **D30 (M).** Using the ODCS file inside PySpark code, so that
  relationships are not defined a second time, is wanted but moves to a
  version after v0.1. The `on` helper of §9.5 is this RFC's proposal
  for it (C).
- **D31 (M).** Checks and tests run without a Spark JVM session. Real
  Spark is only an optional comparison, and the oracle in this
  package's own CI.
- **D32 (M).** The package does not read data for the job. Users read
  with PySpark directly.
- **D33 (M).** The main setting is CI without access to Azure. A
  developer runs `init` to extract schemas into ODCS and completes the
  relationships by hand. That `init` reads no rows unless asked is this
  RFC's reading of it (C), and narrows D8.
- **D34 (M).** Data may enter through libraries other than PySpark,
  including ones that call Spark's Java classes, so users declare these
  entry points. The form in §5.1 is this RFC's proposal (C).
- **D35 (M).** Users choose the functions to check by writing pytest
  tests that call `check()`. The command line finding candidates by
  itself is secondary.
- **D36 (M).** The ideal is schema inference over functions: inputs with
  schemas A and B, a result with schema X, inputs coming from the store
  or from other functions. The rules of §5.2 are this RFC's (C).
- **D37 (M).** Start with three things: `init` from full `abfss://`
  paths; keys and relationships added by hand or through an API that
  loads, edits and saves the file; pytest tests that point at PySpark
  functions. The stages of §17 follow that order.

## 16. Open questions

Each has a recommendation and how sure it is.

- **Q1. Is the remaining opening worth more than Stages 1 and 2?**
  Recommended: decide at the trial after Stage 2. Others have shown the
  idea works; the DataFrame front end and `init` are what is missing,
  and those two stages build them.
  Confidence: medium.
- **Q2. What counts as consent to run code?** Recommended: D20.
  Confidence: high.
- **Q3.** Closed by D24: there is no decorator to name.
- **Q4. Bind by parameter name by default?** Recommended: yes, shown in
  every report as "(name)", with `bind_by_name = false` for teams that
  want tags only. The risk is a parameter called `orders` that holds
  something else. Confidence: medium.
- **Q5. Unproven joins: error or warning?** Recommended: error (D23),
  with `--baseline` for adoption. Confidence: medium.
- **Q6. SQLFrame or real Spark as the default front end?** Recommended:
  SQLFrame, which D31 requires, with Spark as oracle. If K4 fails,
  D31 has to be reopened. Confidence: medium.
- **Q7. Witnesses in v0.1?** Recommended: no. A printed pair of rows
  persuades, but D37's three steps do not need it and none was built.
  Confidence: medium.
- **Q8. One contract file or many?** Recommended: one file per group of
  related tables, not one per table, because a relationship and both
  its ends then sit together. Several files are accepted and merged; a
  relationship across files uses the table's name, which must be unique.
  Confidence: high.
- **Q9. Sign-in for `init` and `verify`.** Recommended: delta-rs's own Azure
  CLI option, for logs and rows alike (2026-12-31: `dazapiz` was meant for
  DuckDB, which is not used). Not run against real storage. Confidence:
  medium.
- **Q10. Keys with a condition.** Recommended: not in v0.1; later a
  custom property naming the filter under which a key holds.
  Confidence: medium.
- **Q11. Notebooks.** Recommended: out of v0.1; the trial counts how much
  of the real code they hold. Confidence: medium.
- **Q12. Report formats.** Recommended: text and JSON in v0.1; SARIF or
  GitHub annotations later. Confidence: high.
- **Q13. How does job code name a relationship, after v0.1?**
  Recommended: by its foreign key column, `orders.customer_id`, which
  every contract already has. ODCS's optional relationship `id` could be
  accepted later.
  Confidence: medium.
- **Q14. Where are entry points declared?** Recommended:
  `pyproject.toml`, so pytest and the command line share them, and
  because checks run in a subprocess that cannot see objects defined in
  `conftest.py`. Confidence: medium.
- **Q15. How much type inference in v0.1?** Recommended: names,
  nullability and keys for everything; types for casts, columns passed
  through, `count`, `sum`, `avg`, `min`, `max` and decimal arithmetic.
  Confidence: medium; the trial counts which expressions real code uses.

## 17. Stages

As adopted. [roadmap.md](roadmap.md) owns the order of work from here on.

1. **Contract.** The model, the ODCS loader and its conventions; the
   editing API of §9.2; `init` from paths, reading Delta logs only.
2. **pytest and columns.** `check()`, the subprocess, the layer over
   SQLFrame, function shapes (§5.3), entry points (§5.1); unknown column,
   table and undeclared-join findings. Usable from here.

   **Trial, before Stage 3.** Run it on real functions and count K1. Run
   K3's comparison. Try `init` against `abfss://`. Decide Q1.
3. **Keys.** The IR, the rules for scan, filter, project, inner and
   left join, aggregate and distinct, with the reference interpreter
   and mutants.
4. **Joins and aggregates.** Many-to-many, fan-out, row loss, output
   keys; the remaining operators.
5. **Signatures.** `returns`, functions as inputs, the Spark type
   table, `infer` (§5.2).
6. **Keeping the contract true.** `init --diff`, `--reader`,
   `--test-keys` and `verify`.
7. **Adoption.** The command line over whole folders, suppression,
   `--baseline`, JSON, `explain`.
8. **0.1.0.** The real-Spark job, documentation, the release. Split from
   Stage 7 on 2026-12-31: publishing is a decision of its own.

Witnesses and generated test tables (§9.3) follow 0.1.0, unless the
trial shows they are needed sooner.

## 18. Sources and verification

Run on 2026-12-29, in a virtualenv outside this repository:

- The prototype of §6.2 and §12.1: fourteen functions, the key
  propagation, the DuckDB oracle and its mutant, the patch layer, the
  source-line stamps, and activation beside pyspark-client 4.3.0.
- The example contract of §3 and the two conventions of §4.2 that add
  fields, against `schema/odcs-json-schema-v3.2.0.json`: no errors.
- Spark Connect's client against a dead endpoint: the plan proto built;
  `spark.sql` hung in retries.
- PyPI's JSON API: `dazsqlcheck` 404; versions and licences of
  sqlframe, sqlglot, deltalake, duckdb, PyYAML, querygate-spark,
  graincheck, grainguard, sqlsure and dblect.

Not run: feeding SQLFrame's SQL to `querygate-spark`. Installing and
running that tool was refused by the session's permission settings, so
K3's comparison is left to the trial after Stage 2.

Run later, on 2026-12-29 and 30, in throwaway scripts with the same
versions and deltalake 1.7.0: entry points (§5.1), chained functions and
their types (§5.2), function shapes (§5.3), creating and editing a
contract (§9.2) and the local lake (§12.3).

Read by the research passes, with the files they cited:

- [ODCS v3.2.0](https://github.com/bitol-io/open-data-contract-standard/tree/v3.2.0):
  `docs/schema.md`, `docs/references.md`, `docs/data-quality.md`,
  `docs/infrastructure-servers.md`, the JSON schema and CHANGELOG.
  `datacontract-cli` 1.3.1's importers and test engine, from its sdist.
- Databricks
  [constraints](https://learn.microsoft.com/en-us/azure/databricks/tables/constraints)
  and Delta's
  [PROTOCOL.md](https://github.com/delta-io/delta/blob/master/PROTOCOL.md).
- SQLFrame 4.13.4, typedspark 1.7.1, pandera 0.37.1, chispa 0.12.0,
  sparklineage 0.2.6 and databricks-labs-pylint 0.5.0 in source;
  Sparkless, mock-pyspark and the tools of §2.1 in their READMEs.
- Spark v4.3.0: `DistinctKeyVisitor.scala`,
  `LogicalPlanDistinctKeys.scala`, `Optimizer.scala`, the
  `connector/catalog/constraints` classes, and
  `python/pyspark/sql/connect`.
- Paulley, [Exploiting Functional Dependence in Query
  Optimization](https://cs.uwaterloo.ca/research/tr/2000/11/CS-2000-11.thesis.pdf),
  sections 2.5, 3.2, 3.7 and 4.2; Simmen, Shekita and Malkemus (SIGMOD
  1996); Klug (1980) in part.
- CockroachDB `pkg/sql/opt/props/func_dep.go`, `multiplicity.go` and
  `memo/multiplicity_builder.go`; Calcite `RelMdUniqueKeys.java` and
  `RelMdColumnUniqueness.java`; DataFusion
  `functional_dependencies.rs`; Materialize `relation.rs`; SQLGlot
  `optimizer/eliminate_joins.py`.
- arXiv [2601.00995](https://arxiv.org/abs/2601.00995),
  [2608.12375](https://arxiv.org/abs/2608.12375) and
  [2611.29009](https://arxiv.org/abs/2611.29009).
- The documentation of Looker, Malloy, Cube, MetricFlow and Power BI
  on joins and fan-out.

Not read: Darwen's chapter; the Paulley and Larson 1994 paper (the
thesis stood in); the Trino, DuckDB and PrestoDB sources; any closed
product. The search for a DataFrame-API checker covered PyPI names,
GitHub repository search and the web, not GitHub code search.
