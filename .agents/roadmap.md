# dazsqlcheck: roadmap

Target: v0.1.0, the first PyPI release. Implements [design.md](design.md);
section numbers below are that file's.
Tracked in [v0.1.0 (#4)](https://github.com/pedrobtz/py-dazsqlcheck/issues/4).

## CI policy

Tests run through
[`py-actions`](https://github.com/pedrobtz/py-actions)' `tests.yml@v1`.

| Profile | Runs | When |
| --- | --- | --- |
| Quick, `ci.yml` | ruff; pytest on Ubuntu, oldest and newest Python | Every pull request |
| Full, `full.yml` | Every Python on Linux and Windows, both ends on macOS, lowest and newest dependencies, the built wheel, a comparison with real Spark | Push to `main`, weekly, by hand, label `full-ci` |

The newest-dependencies job runs weekly because SQLFrame releases often and
the checks depend on the shape of its plans (§11).

## Stages

One pull request each.

| Stage | Contents | Design | Status |
| --- | --- | --- | --- |
| 0 | Package structure and CI | | Done |
| 1 | Contract: read, edit and save ODCS; `init` from Delta table paths | §4, §9.2, §10 | Done |
| 2 | `check()` in pytest: function shapes, entry points, unknown columns and tables, undeclared joins | §5, §6 | Done |
| Trial | Run on real functions; compare with `querygate-spark`; `init` against `abfss://`. Decide whether to continue | §14, Q1 | Continue; three parts open |
| 3 | Key propagation, with its reference interpreter and mutants | §7, §12 | Done |
| 4 | Many-to-many joins, fan-out, row loss, output keys | §7.3, §8 | Done |
| 5 | Function signatures: `returns`, chains, Spark's result types | §5.2 | Done |
| 6 | Keeping the contract true: `init --diff`, `--reader`, `--test-keys`, `verify` | §10 | Done |
| 7 | Command line over folders, settings, comments, baseline, JSON, `explain` | §9 | Done |
| 8 | Real Spark in CI, documentation, 0.1.0 on PyPI | §12.2 | Done; 0.1.0 published 2026-12-31 |

## Exit criteria

- **Stage 1.** From three local Delta tables, `init` writes one file that
  validates against the ODCS v3.2.0 schema. Adding keys and relationships in
  code changes nothing else in the file, comments included. A relationship to
  a missing column, another type or a column that is no key raises.
- **Stage 2.** With no Java and no storage, each function shape of §5.3 is
  traced; a misspelled column and an undeclared join fail the test, and their
  corrected versions pass. A test that checks nothing fails.
- **Trial** ([#5](https://github.com/pedrobtz/py-dazsqlcheck/issues/5)).
  Four things are recorded, dated, in the design:
  - What `check()` makes of a realistic case. No real codebase is at hand
    (2026-12-30), so `examples/retail` was written for this; its first results
    are in §14. A case written here cannot answer K1, which stays open until a
    real codebase can be tried.
  - K3's comparison with `grainlint` and `querygate-spark`.
  - One `init` against real `abfss://` storage, with the sign-in it used, and
    one `check()` with the contract it wrote.
  - The maintainer's answer to Q1: continue, change course or stop.
    Continue (2026-12-30), before the other three are done: they need a real
    codebase, other tools and an Azure account.

  Only counts and rewritten examples enter this repository.

- **Stage 3.** Every key, NOT NULL, equality and constant that is claimed holds
  on rows: for random plans over the rules, and for random DataFrame and SQL
  jobs run by SQLite. A wrong version of each rule is refuted by the same
  tests. In `examples/retail` a join of a table with its own group, or with the
  first row of each, needs no `allow`.

- **Stage 4.** For random DataFrame and SQL jobs, each value depends only on the
  rows it is said to come from, and is there once where that is claimed, on rows
  that SQLite gives. Each kind of finding has cases that must be found and
  correct ones that must not. In `examples/retail` the two double counts that
  Stage 3 missed are found, and no correct job needs a new `allow`.

- **Stage 5.** For a list of over 1,000 expressions, no type is given that real Spark
  does not give, with ANSI mode or without, and those not known are listed. Results
  and writes that differ from the contract are found: a column less, another type, a
  key that does not hold. A function takes what another declares, or else what it
  gives. An inferred entry, added to the contract, is matched by its function.

- **Stage 6.** A column added, removed or retyped in the store is found by
  `init --diff`, which writes nothing. Duplicates, NULLs and orphans planted in
  local Delta tables are found by `--test-keys` and by `verify`; a table that
  cannot be read and a sample are never a pass. The date is recorded only if all
  holds, and the report says if the contract has changed since. `--reader` copies
  the columns of what a library returns, tried once in a real Spark session.

- **Stage 7.** `list` finds the functions of a folder without running code. `check`
  runs nothing without consent, and fails if it finds nothing to check. A finding
  can be allowed by a comment with a reason, only where `allow` could, and an unused
  one is told. With a baseline only new findings fail, also after lines move.
  In `examples/retail` the command line runs all 20 functions, and its only errors
  are joins that the tests there allow.

- **Stage 8.** A CI job with Java compares with Spark 4.3, and fails if either says
  something else: the type of each listed expression; which names are refused; the keys,
  NOT NULL and constants claimed of random jobs, on the rows that Spark gives; the rows of
  the traced SQL; and columns, types and keys of the jobs of `examples/retail`. Each part
  has been seen to fail on a planted mistake. Every finding is documented with an example
  that the tests run. The built wheel checks a function without PySpark installed. A tag
  publishes only if it is the package's version. Publishing itself is the maintainer's
  decision, after a trusted publisher is set up on PyPI.

- **Website** (2026-12-31, a pull request of its own before publishing). As `py-dazdiff`'s:
  `great-docs` builds it from the README, `user_guide/` and the docstrings, on every pull
  request, and `main` publishes it to GitHub Pages. The tests run the walkthrough and the
  examples of the findings, and fail if a page, public name, command or setting is missing.
