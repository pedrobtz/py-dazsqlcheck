"""The command line over whole folders: `list`, `check` and `explain`, and its settings."""

import json
import textwrap

import pytest
import shop

import dazsqlcheck as dsc
from dazsqlcheck.cli import main
from dazsqlcheck.discover import comments, module_of, scan

GOOD = """
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def per_order(order_items: DataFrame) -> DataFrame:
    return order_items.groupBy("order_id").agg(F.sum("qty").alias("qty"))
"""
BAD = """
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def revenue(orders: DataFrame, order_items: DataFrame) -> DataFrame:
    joined = orders.join(order_items, "order_id")
    return joined.groupBy("customer_id").agg(F.sum("amount").alias("amount"))
"""


@pytest.fixture
def project(tmp_path, monkeypatch):
    """Write a project: files by path, and the settings under [tool.dazsqlcheck]."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PYTHONDONTWRITEBYTECODE", "1")
    (tmp_path / "shop.yaml").write_text(shop.CONTRACT, encoding="utf-8")

    def write(files, settings=""):
        head = '[tool.dazsqlcheck]\ncontract = "shop.yaml"\nrun = true\npaths = ["src"]\n'
        text = settings if settings.startswith("[tool.dazsqlcheck]") else head + settings
        (tmp_path / "pyproject.toml").write_text(text, encoding="utf-8")
        for name, source in files.items():
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(textwrap.dedent(source), encoding="utf-8")
        return tmp_path

    return write


@pytest.fixture
def run(capsys):
    def go(*arguments):
        code = main([str(a) for a in arguments])
        return code, *capsys.readouterr()

    return go


def found(run, *arguments):
    """The findings of a run, as (function, rule, severity)."""
    code, out, err = run("check", "--format", "json", *arguments)
    assert not err, err
    result = json.loads(out)
    return code, [
        (f["function"], g["rule"], g["severity"])
        for f in result["functions"]
        for g in f["findings"]
    ]


# Which functions


def names(tmp_path, source):
    path = tmp_path / "m.py"
    path.write_text(textwrap.dedent(source), encoding="utf-8")
    return [f.name for f in scan(path) if f.candidate]


@pytest.mark.parametrize(
    "source",
    [
        "from pyspark.sql import DataFrame\ndef f(a: DataFrame): ...",
        "from pyspark.sql import DataFrame as D\ndef f(a: D): ...",
        "from pyspark.sql.dataframe import DataFrame\ndef f(a: DataFrame): ...",
        "from pyspark.sql.connect.dataframe import DataFrame\ndef f(a: DataFrame): ...",
        "import pyspark.sql as ps\ndef f(a: ps.DataFrame): ...",
        "import pyspark.sql\ndef f(a: pyspark.sql.DataFrame): ...",
        "from pyspark import sql\ndef f(a: sql.DataFrame): ...",
        "from pyspark.sql import DataFrame\ndef f(a: 'DataFrame'): ...",
        "from pyspark.sql import DataFrame\ndef f(a: DataFrame | None = None): ...",
        "from pyspark.sql import DataFrame\nfrom typing import Optional\ndef f(a: Optional[DataFrame]): ...",
        "from pyspark.sql import DataFrame\nfrom typing import Annotated\n"
        "def f(a: Annotated[DataFrame, 'table:orders']): ...",
        "from pyspark.sql import DataFrame\ndef f(*, a: DataFrame): ...",
        "from pyspark.sql import DataFrame\ndef f() -> DataFrame: ...",
        "from pyspark.sql import SparkSession\ndef f(s: SparkSession) -> None: ...",
        "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from pyspark.sql import DataFrame\n"
        "def f(a: 'DataFrame'): ...",
    ],
)
def test_functions_that_are_checked(tmp_path, source):
    assert names(tmp_path, source) == ["f"]


@pytest.mark.parametrize(
    "source",
    [
        "from pandas import DataFrame\ndef f(a: DataFrame) -> DataFrame: ...",
        "from polars import DataFrame\ndef f(a: DataFrame): ...",
        "from pyspark.pandas import DataFrame\ndef f(a: DataFrame): ...",
        "from pyspark.sql import DataFrame\ndef f(a): ...",
        "from pyspark.sql import DataFrame\ndef f(a: list[int]): ...",
        "from pyspark.sql import DataFrame\nclass C:\n    def f(self, a: DataFrame): ...",
        "from pyspark.sql import DataFrame\ndef g():\n    def f(a: DataFrame): ...",
    ],
)
def test_functions_that_are_not(tmp_path, source):
    assert names(tmp_path, source) == []


@pytest.mark.parametrize(
    ("file", "given", "packages", "module"),
    [
        ("src/acme/jobs.py", "src", ["src/acme"], "acme.jobs"),
        ("src/acme/jobs.py", "src", [], "acme.jobs"),  # a folder without __init__.py
        ("src/acme/jobs.py", ".", ["src/acme"], "acme.jobs"),
        ("src/acme/jobs.py", ".", [], "acme.jobs"),
        ("src/acme/jobs.py", "src/acme", ["src/acme"], "acme.jobs"),
        ("src/acme/jobs.py", "src/acme/jobs.py", ["src/acme"], "acme.jobs"),
        ("src/acme/__init__.py", "src", ["src/acme"], "acme"),
        ("jobs.py", ".", [], "jobs"),
        ("jobs.py", "jobs.py", [], "jobs"),
    ],
)
def test_the_module_of_a_file(tmp_path, file, given, packages, module):
    path = tmp_path / file
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    for package in packages:
        (tmp_path / package / "__init__.py").touch()
    root, name = module_of(path, tmp_path / given)
    assert name == module
    parts = module.split(".")
    assert root.joinpath(*parts).with_suffix(".py") == path or root.joinpath(*parts) == path.parent


# list


def test_list_runs_nothing(project, run):
    source = "raise SystemExit('it ran')\n" + BAD + "\ndef g(x: DataFrame, n: int): ...\n"
    project({"src/jobs.py": source})
    code, out, _ = run("list")
    assert code == 0
    assert out.splitlines() == [
        "jobs:revenue  src/jobs.py:6",
        "  orders <- orders (name)",
        "  order_items <- order_items (name)",
        "jobs:g  src/jobs.py:10",
        "  x has no table",
        "  n has no value",
        "2 functions, 1 of them lacks a table or a value",
    ]


def test_list_knows_the_settings(project, run):
    settings = '[tool.dazsqlcheck.functions."jobs:g"]\ntables = {x = "orders"}\nargs = {n = 1}\n'
    source = GOOD + "\ndef g(x: DataFrame, n: int): ...\ndef h(y): ...\n"
    project({"src/jobs.py": source}, settings)
    out = run("list")[1]
    assert "  x <- orders (settings)\n" in out
    assert "no table" not in out and "no value" not in out
    assert "jobs:h" not in out


def test_list_tells_how_each_parameter_is_filled(project, run):
    source = """
    from typing import Annotated
    from pyspark.sql import DataFrame
    def f(spark, a: Annotated[DataFrame, "table:orders"], b: DataFrame | None = None, *, c=1, d):
        ...
    def g(a: Annotated[DataFrame, "table:ordres"], totals: DataFrame): ...
    def h(spark): ...
    """
    folder = project({"src/jobs.py": source})
    text = shop.CONTRACT + "  - {name: totals, physicalType: function, properties: []}\n"
    (folder / "shop.yaml").write_text(text, encoding="utf-8")
    assert run("list")[1].splitlines() == [
        "jobs:f  src/jobs.py:4",
        "  a <- orders (annotation)",
        "  d has no value",
        "jobs:g  src/jobs.py:6",
        "  a <- ordres (annotation): no such table",
        "  totals has no table",
        "jobs:h  src/jobs.py:7",
        "3 functions, 2 of them lack a table or a value",
    ]


def test_hidden_folders_and_environments_are_left_out(project, run):
    folder = project(
        {"jobs.py": GOOD, ".venv/lib/x.py": BAD, "env/lib/site-packages/y.py": "def f(:"}
    )
    assert run("list", folder)[1].splitlines()[-1].startswith("1 function,")


def test_settings_hold_from_a_folder_below(project, run, monkeypatch):
    folder = project({"src/jobs.py": BAD}, 'baseline = "known.json"\n')
    assert run("check", "--update-baseline")[0] == 0
    monkeypatch.chdir(folder / "src")
    assert run("check")[0] == 0


# check


def test_a_folder(project, run):
    project({"src/acme/__init__.py": "", "src/acme/good.py": GOOD, "src/acme/bad.py": BAD})
    code, out, _ = run("check")
    assert code == 1
    assert "acme.bad:revenue" in out
    assert "src/acme/bad.py:7" in out
    assert out.splitlines()[-1] == "2 functions checked: 1 error, 0 warnings"
    assert run("check", "src/acme/good.py")[0] == 0
    assert run("check", "acme.good:per_order")[0] == 0
    assert run("check", "src/acme/bad.py::revenue")[0] == 1


def test_nothing_runs_without_consent(project, run):
    source = "open('ran', 'w').close()\n" + GOOD
    folder = project(
        {"src/jobs.py": source},
        '[tool.dazsqlcheck]\ncontract = "shop.yaml"\npaths = ["src"]\n',
    )
    code, _, err = run("check")
    assert code == 2
    assert "--run" in err
    assert not (folder / "ran").exists()
    assert run("check", "--run")[0] == 0
    assert (folder / "ran").exists()


def test_two_files_of_one_name(project, run):
    folder = project({"a/jobs.py": GOOD, "b/jobs.py": BAD})
    code, rules = found(run, folder / "a", folder / "b")
    assert (code, rules) == (1, [("jobs:revenue", "fan-out", "error")])


def test_settings_of_a_function(project, run):
    source = """
    from pyspark.sql import functions as F
    def job(a, b, day):
        both = a.join(b, "order_id").where(F.col("order_date") > day)
        return both.groupBy("customer_id").agg(F.sum("amount").alias("amount"))
    """
    settings = """
    [tool.dazsqlcheck.functions."jobs:job"]
    tables = {a = "orders", b = "order_items"}
    args = {day = "2026-01-01"}
    key = "customer_id"
    """
    project({"src/jobs.py": source}, settings)
    assert found(run) == (1, [("jobs:job", "fan-out", "error")])
    project({}, settings + 'allow = {fan-out = "a test"}\n')
    assert found(run) == (0, [("jobs:job", "fan-out", "allowed")])


def test_a_function_of_the_settings_needs_no_annotation(project, run):
    source = GOOD + "\ndef plain(df): return df\n"
    settings = '[tool.dazsqlcheck.functions."jobs:plain"]\ntables = {df = "orders"}\n'
    project({"src/jobs.py": source}, settings)
    assert run("check", "src")[1].endswith("2 functions checked: 0 errors, 0 warnings\n")


def test_a_function_found_and_named_counts_as_named(project, run):
    project({"src/jobs.py": GOOD + "\ndef helper(df: DataFrame): return df\n"})
    assert found(run, "src", "jobs:helper") == (1, [("jobs:helper", "not-checked", "error")])


def test_what_cannot_be_checked(project, run):
    # A helper that nobody named is no error. One in the settings is.
    source = GOOD + "\ndef helper(df: DataFrame): return df\n"
    project({"src/jobs.py": source})
    assert found(run) == (0, [("jobs:helper", "not-checked", "warning")])
    assert found(run, "--strict")[0] == 1
    project({}, '[tool.dazsqlcheck.functions."jobs:helper"]\nkey = "a"\n')
    assert found(run) == (1, [("jobs:helper", "not-checked", "error")])
    project({}, '[tool.dazsqlcheck.functions."jobs:gone"]\nkey = "a"\n')
    assert ("jobs:gone", "not-checked", "error") in found(run)[1]
    assert found(run, "jobs:helper")[0] == 1  # named on the command line


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ('contracts = ["x"]\n', "contracts"),
        ('[tool.dazsqlcheck.functions."jobs:f"]\ntable = {}\n', "table"),
        ('[tool.dazsqlcheck.functions."jobs.f"]\nkey = "a"\n', "module:function"),
        ('[tool.dazsqlcheck.functions."jobs:per_order"]\nallow = {fan-out = ""}\n', "reason"),
        ('[tool.dazsqlcheck]\ncontract = "none.yaml"\nrun = true\npaths = ["src"]\n', "none.yaml"),
        ('[tool.dazsqlcheck]\nrun = true\npaths = ["src"]\n', "contract"),
        ('[tool.dazsqlcheck]\nrun = "yes"\n', "run"),
        (
            '[tool.dazsqlcheck]\ncontract = "shop.yaml"\nrun = true\npaths = ["nowhere"]\n',
            "nowhere",
        ),
    ],
)
def test_wrong_settings(project, run, settings, message):
    project({"src/jobs.py": GOOD}, settings)
    code, _, err = run("check")
    assert code == 2
    assert message in err


def test_a_missing_path_of_windows_is_no_function(project, run):
    project({"src/jobs.py": GOOD})
    code, _, err = run("check", r"D:\work\nowhere")
    assert code == 2
    assert "no file or folder" in err
    code, _, err = run("explain", r"D:\work\jobs.py")
    assert code == 2
    assert "name one function" in err


def test_nothing_found_is_not_a_pass(project, run):
    project({"src/jobs.py": "x = 1\n"})
    code, _, err = run("check")
    assert code == 2
    assert "no function" in err


def test_a_file_that_is_no_python(project, run):
    project({"src/jobs.py": GOOD, "src/broken.py": "def f(:\n"})
    code, _, err = run("check")
    assert code == 2
    assert "broken.py" in err


def test_json(project, run):
    project({"src/jobs.py": BAD})
    result = json.loads(run("check", "--format", "json")[1])
    [function] = result["functions"]
    assert (result["errors"], result["warnings"]) == (1, 0)
    assert function["function"] == "jobs:revenue"
    assert function["bindings"] == ["orders <- orders (name)", "order_items <- order_items (name)"]
    [finding] = function["findings"]
    assert (finding["file"], finding["line"], finding["about"]) == ("src/jobs.py", 7, "sum(amount)")


# Comments


def commented(comment, above=False):
    line = '    return joined.groupBy("customer_id").agg(F.sum("amount").alias("amount"))'
    assert line in BAD
    return BAD.replace(line, f"    {comment}\n{line}" if above else f"{line}  {comment}")


@pytest.mark.parametrize("above", [True, False])
def test_a_comment_allows_a_finding(project, run, above):
    source = commented("# dazsqlcheck: allow[fan-out] one item each", above)
    project({"src/jobs.py": source})
    assert found(run) == (0, [("jobs:revenue", "fan-out", "allowed")])
    assert "allowed: one item each" in run("check")[1]


def test_a_comment_counts_in_a_test_too(project, tmp_path, monkeypatch):
    project({"commented_jobs.py": commented("# dazsqlcheck: allow[fan-out] one item each")})
    monkeypatch.syspath_prepend(tmp_path)
    dsc.check("commented_jobs:revenue", dsc.Contract(shop.CONTRACT)).assert_ok()


@pytest.mark.parametrize(
    "comment",
    [
        "# dazsqlcheck: allow[fan-out]",
        "# dazsqlcheck: allow[row-loss] a reason",
        "# dazsqlcheck: allow one item each",
        "# allow[fan-out] one item each",
    ],
)
def test_a_comment_that_allows_nothing(project, run, comment):
    project({"src/jobs.py": commented(comment)})
    code, rules = found(run)
    assert code == 1
    assert ("jobs:revenue", "fan-out", "error") in rules
    # One that names a rule and matches nothing is told.
    unused = ("jobs:revenue", "unused-allow", "warning") in rules
    assert unused == ("dazsqlcheck: allow[" in comment)


def test_a_comment_cannot_allow_a_mistake(project, run):
    source = GOOD.replace('"order_id"', '"ordr_id"').rstrip()
    source += "  # dazsqlcheck: allow[unknown-column] it is fine\n"
    project({"src/jobs.py": source})
    assert ("jobs:per_order", "unknown-column", "error") in found(run)[1]


def test_only_comments_of_the_function_are_told(project, run):
    project({"src/jobs.py": GOOD + "\nX = 1  # dazsqlcheck: allow[fan-out] of no function\n"})
    assert found(run) == (0, [])


def test_a_comment_after_text_of_several_lines(tmp_path):
    path = tmp_path / "m.py"
    path.write_text('x = """\na\n"""  # dazsqlcheck: allow[fan-out] why\ny = 1\n', encoding="utf-8")
    assert [(c.line, c.about) for c in comments(path)] == [(3, 3)]


def test_a_comment_in_text_is_no_comment(project, run):
    text = "x = '''\n# dazsqlcheck: allow[fan-out] no\n'''"
    project({"src/jobs.py": GOOD.replace("    return", f"    {text}\n    return")})
    assert found(run) == (0, [])


def test_an_unused_comment_of_what_was_not_checked_is_not_told(project, run):
    source = GOOD.replace("order_items:", "df:").replace("order_items.", "df.")
    source = source.rstrip() + "  # dazsqlcheck: allow[fan-out] who knows\n"
    project({"src/jobs.py": source})
    assert found(run)[1] == [("jobs:per_order", "not-checked", "warning")]


def test_a_comment_in_a_helper_counts_for_who_calls_it(project, run):
    helper = """
    from pyspark.sql import functions as F
    def total(df):
        return df.groupBy("customer_id").agg(F.sum("amount"))  # dazsqlcheck: allow[fan-out] ok
    """
    job = """
    from pyspark.sql import DataFrame
    from helper import total
    def f(orders: DataFrame, order_items: DataFrame):
        return total(orders.join(order_items, "order_id"))
    """
    project({"src/helper.py": helper, "src/jobs.py": job})
    assert found(run) == (0, [("jobs:f", "fan-out", "allowed")])


# Baseline


def test_a_baseline(project, run):
    folder = project({"src/jobs.py": BAD}, 'baseline = "known.json"\n')
    code, _, err = run("check")
    assert code == 2 and "--update-baseline" in err
    project({})
    assert "needs --baseline" in run("check", "--update-baseline")[2]
    project({}, 'baseline = "known.json"\n')
    assert run("check", "--update-baseline")[0] == 0
    before = (folder / "known.json").read_bytes()
    assert found(run) == (0, [("jobs:revenue", "fan-out", "known")])
    assert "1 known" in run("check")[1]
    # Lines move, and it is still the same finding.
    project({"src/jobs.py": "\n\n# new\n" + BAD}, 'baseline = "known.json"\n')
    assert found(run)[0] == 0
    # A second one of its kind is new.
    twice = BAD.replace('.alias("amount"))', '.alias("a"), F.avg("amount").alias("b"))')
    project({"src/jobs.py": twice}, 'baseline = "known.json"\n')
    assert found(run) == (
        1,
        [("jobs:revenue", "fan-out", "known"), ("jobs:revenue", "fan-out", "error")],
    )
    assert (folder / "known.json").read_bytes() == before


def test_a_baseline_that_is_no_longer_needed(project, run):
    folder = project({"src/jobs.py": BAD, "src/other.py": BAD})
    run("check", "--baseline", "known.json", "--update-baseline")
    project({"src/jobs.py": BAD.replace("F.sum", "F.max")})
    code, out, _ = run("check", "--baseline", "known.json")
    assert code == 0
    assert "1 finding of the baseline is gone" in out
    # An update of one file leaves the others.
    run("check", "src/jobs.py", "--baseline", "known.json", "--update-baseline")
    known = json.loads((folder / "known.json").read_text(encoding="utf-8"))
    assert [entry["function"] for entry in known["findings"]] == ["other:revenue"]
    out = run("check", "src/jobs.py", "--baseline", "known.json")[1]
    assert "gone" not in out


def test_the_same_finding_twice_needs_two_entries(project, run):
    join = '    parcels.join(orders, parcels.order_id == orders.order_id, "left").count()\n'
    source = "from pyspark.sql import DataFrame\ndef f(parcels: DataFrame, orders: DataFrame):\n"
    project({"src/jobs.py": source + join})
    run("check", "--baseline", "known.json", "--update-baseline")
    assert found(run, "--baseline", "known.json")[0] == 0
    project({"src/jobs.py": source + join + join})
    severities = [s for _, r, s in found(run, "--baseline", "known.json")[1] if r[:5] == "undec"]
    assert severities == ["known", "error"]


@pytest.mark.parametrize("text", ["{", "[]", '{"findings": [1]}'])
def test_a_baseline_that_cannot_be_read(project, run, text):
    folder = project({"src/jobs.py": GOOD})
    (folder / "known.json").write_text(text, encoding="utf-8")
    code, _, err = run("check", "--baseline", "known.json")
    assert code == 2
    assert "known.json" in err


# explain


def test_explain(project, run):
    project({"src/jobs.py": BAD})
    code, out, _ = run("explain", "src/jobs.py::revenue")
    assert code == 1
    lines = [line.split() for line in out.splitlines()]
    assert ["src/jobs.py:6", "join", "one", "row", "per", "order_id,", "line_no"] in lines
    assert ["src/jobs.py:7", "agg", "one", "row", "per", "customer_id"] in lines
    assert "fan-out" in out


def test_explain_without_a_key(project, run):
    source = """
    from pyspark.sql import DataFrame
    from pyspark.sql import functions as F
    def f(orders: DataFrame):
        amounts = orders.select("amount")
        return amounts.agg(F.sum("amount").alias("s"))
    """
    project({"src/jobs.py": source})
    code, out, _ = run("explain", "jobs:f")
    assert code == 0
    assert "select" in out and "no key is known" in out
    assert "one row\n" in out
    assert run("explain", "src")[0] == 2


def test_explain_sql_and_keys_that_may_be_null(project, run):
    source = """
    from pyspark.sql import SparkSession
    def f(spark: SparkSession):
        lines = spark.sql("SELECT order_id, line_no FROM order_items")
        orders = spark.table("orders").select("order_id", "customer_id")
        return orders.join(spark.table("customers"), "customer_id", "right").select("order_id")
    """
    project({"src/jobs.py": source})
    out = run("explain", "jobs:f")[1]
    assert "src/jobs.py:4  sql     one row per order_id, line_no\n" in out
    assert "one row per order_id if not NULL\n" in out


def test_the_contract_of_the_settings_serves_the_other_commands(project, run):
    project({"src/jobs.py": GOOD})
    assert "- name: per_order" in run("infer", "jobs:per_order")[1]
    assert run("verify")[0] == 1  # its tables are nowhere
