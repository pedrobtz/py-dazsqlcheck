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
| Full, `full.yml` | Every Python on Linux and Windows, both ends on macOS, lowest and newest dependencies, the built wheel | Push to `main`, weekly, by hand, label `full-ci` |

The newest-dependencies job runs weekly because SQLFrame releases often and
the checks depend on the shape of its plans (§11).

## Stages

One pull request each.

| Stage | Contents | Design | Status |
| --- | --- | --- | --- |
| 0 | Package structure and CI | | Done |
| 1 | Contract: read, edit and save ODCS; `init` from Delta table paths | §4, §9.2, §10 | Done |
| 2 | `check()` in pytest: function shapes, entry points, unknown columns and tables, undeclared joins | §5, §6 | Done |
| Trial | Run on real functions; compare with `querygate-spark`; `init` against `abfss://`. Decide whether to continue | §14, Q1 | Next |
| 3 | Key propagation, with its reference interpreter and mutants | §7, §12 | |
| 4 | Many-to-many joins, fan-out, row loss, output keys | §7.3, §8 | |
| 5 | Function signatures: `returns`, chains, Spark's result types | §5.2 | |
| 6 | Keeping the contract true: `init --diff`, `--reader`, `--test-keys`, `verify` | §10 | |
| 7 | Command line over folders, suppression, baseline, documentation, 0.1.0 | §9 | |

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

  Only counts and rewritten examples enter this repository.

Stages 3 to 7 get theirs, and their issues, if the trial says to continue.
