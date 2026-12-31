# dazsqlcheck

Checks the queries PySpark functions build against tables, keys and
relationships declared in an ODCS file, without Spark, a JVM or access to the
data. Repository `py-dazsqlcheck`; distribution, import and command name
`dazsqlcheck`.

## Shared conventions

<!-- r-skills: shared-rules -->

The shared rules come from the [r-skills](https://github.com/pedrobtz/r-skills)
plugin's `rules/`, loaded at session start because of the marker above: the
common part and the Python part. Never copy them here. Where this file and a
shared rule disagree, this file wins. Cloud sessions run without them.

## Where things are decided

- `.agents/design.md` is the single source of truth for what the package is and
  why. It outranks this file. A decision changes the design, with a dated
  one-line reason.
- `.agents/roadmap.md` owns the order of work, exit criteria and CI policy.
  Each stage is one pull request, which also updates the stage table.

## Commands

```sh
uv sync                  # install, including the dev group
uv run pytest            # tests
uv run ruff check .      # lint
uv run ruff format .     # format
uv build --clear         # sdist and wheel into dist/
```

The website, with Quarto installed, into `great-docs/_site`:

```sh
uv run --frozen --isolated --python 3.13 --with great-docs==0.17.0 great-docs build
```

With Java 17 or later, compare with real Spark (3 minutes; name a part to run only that):

```sh
uv run --frozen --isolated --no-dev --python 3.12 --with pyspark==4.3.0 --with delta-spark \
  --with pytest python tests/compare_spark.py [types|mistakes|jobs|retail]
```

## CI

`ci.yml` (quick) and `full.yml` call `tests.yml@v1` of
[`py-actions`](https://github.com/pedrobtz/py-actions). Pull requests run quick;
the label `full-ci` adds full, with the comparison with Spark. A change to how
tests run on every project belongs in `py-actions`, not here.

## Code

- `contract.py`: the ODCS file and its edits. `model.py`: what the rest of the
  package sees of it. `yamlfile.py`: text in and out without disturbing layout.
- `delta.py`: the only module that touches storage. `init.py`: `init`, `--diff`, `--reader` and
  the guesses. `verify.py`: tests keys on the rows, declared or guessed. `types.py`: Spark type
  names.
- `checks.py`: `check()`, which starts a process for each function. `worker.py`:
  that process: binds parameters, calls the function. `report.py`: the result.
- `folders.py`: the command line's `list` and `check` over a project. `discover.py`: functions and
  comments, from source alone. `project.py`: the settings. `baseline.py`: known findings.
- `layer.py`: `pyspark` without Spark, by changing SQLFrame in place. Only the
  worker may import it, or `readers.py`, the entry points.
- `plan.py`: reads the queries: unknown columns, what each join compares, what is known of
  the rows, and from which rows each value comes, for sums that count twice.
  `keys.py`: the rules for that, which know nothing of SQL.
  `tests/test_keys.py` tests the rules and `tests/test_facts.py` the reading, on rows;
  `tests/test_counts.py` has the cases. `tests/shop.py` is the contract they share.
- `results.py`: the type Spark gives an expression. `tests/ask_spark.py` asks real Spark and writes
  `tests/spark_says.py`; run it by hand when a case is added. `outputs.py`: compares a result or a
  write with a table of the contract.
- `pytest_plugin.py`: loaded by every pytest run, so it imports nothing heavy.
- The website is `great-docs.yml` (what the reference lists), `user_guide/*.qmd`, the docstrings,
  and `README.md` as its front page. `docs.yml` publishes it to GitHub Pages. `tests/test_docs.py`
  runs the examples of `findings.qmd`, which has every rule, and of `get-started.qmd`. A new
  public name, page, command or setting has to be added there.
- `examples/retail`: a realistic project. `tests/test_retail.py` plants mistakes in it.

## Rules

- Production code never imports this package in 0.1.0 (design D10).
- Nothing in the checks may need Java, Spark or the network (D31, D33).
- What cannot be proven is reported as unknown, never as a pass (D13).
- A dependency is added by the stage that first uses it.
- Tests build their own Delta tables under `tmp_path`; no data files are
  committed. Never put real storage accounts, table names or code from a
  user's project in this public repository.
- A test must have been seen to fail: break what it guards once.
- User-visible changes get a line under `## Unreleased` in `CHANGELOG.md`.

## Definition of done

Tests and `ruff check` / `ruff format --check` pass locally, and the pull
request's checks are green. Merge with a merge commit, and only when told to.

## Release

Set the version without its `.dev0`, rename `## Unreleased` in `CHANGELOG.md` to
`## <version> (YYYY-MM-DD)`, and merge. `release.yml` run by
hand uploads to TestPyPI; a pushed tag `v<version>` publishes to PyPI, once the user
approves the run, and then makes the GitHub release from that section. Then set the next `.dev0` version and add `## Unreleased`. Only when told to.
