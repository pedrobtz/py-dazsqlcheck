"""`init --reader`: schemas from the function of a library that opens a table.

The library here is made up, and so is Spark's session. The schemas are PySpark's own.
"""

import textwrap

import pytest

import dazsqlcheck as dsc
from dazsqlcheck.cli import main

LIBRARY = """
from pyspark.sql import SparkSession
from pyspark.sql import types as T

class Frame:
    def __init__(self, *fields):
        self.schema = T.StructType(list(fields))

TABLES = {
    "orders": Frame(T.StructField("order_id", T.LongType(), False),
                    T.StructField("price", T.DecimalType(18, 2)),
                    T.StructField("tags", T.ArrayType(T.StringType())),
                    T.StructField("_loaded", T.TimestampNTZType())),
    "gold.customers-v2": Frame(T.StructField("customer_id", T.IntegerType())),
}
SESSIONS = []

def read_table(name): return TABLES[name]
def with_session(spark, name, version=None):
    SESSIONS.append(spark)
    return TABLES[name]
def annotated(name, *, session: "SparkSession"):
    SESSIONS.append(session)
    return TABLES[name]
def optional(name, spark=None):
    SESSIONS.append(spark)
    return TABLES[name]
def by_location(path): return TABLES[path.split("/")[-1]]
def no_frame(name): return 5
class Client:
    def read(self, name): return TABLES[name]
"""


@pytest.fixture
def library(tmp_path, monkeypatch):
    (tmp_path / "acmelake.py").write_text(textwrap.dedent(LIBRARY), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.setattr("dazsqlcheck.init._session", lambda: "the session")
    monkeypatch.delitem(__import__("sys").modules, "acmelake", raising=False)
    return tmp_path


def init(*arguments):
    return main(["init", *arguments, "-o", "x.odcs.yaml"])


def test_columns_come_from_what_the_reader_returns(library, odcs_errors):
    assert init("orders", "customers=gold.customers-v2", "--reader", "acmelake.read_table") == 0
    contract = dsc.load_contract("x.odcs.yaml")
    assert contract.tables["orders"].columns == (
        dsc.Column("order_id", "bigint", nullable=False),
        dsc.Column("price", "decimal(18,2)"),
        dsc.Column("tags", "array<string>"),
        dsc.Column("_loaded", "timestamp_ntz"),
    )
    assert contract.tables["orders"].locations == ()
    # The library's own name, by which a job reads it
    assert contract.find_table("gold.customers-v2").name == "customers"
    assert odcs_errors(contract.text()) == []


@pytest.mark.parametrize("reader", ["with_session", "annotated"])
def test_a_reader_that_wants_the_session(library, reader):
    assert init("orders", "--reader", f"acmelake.{reader}") == 0
    import acmelake

    assert acmelake.SESSIONS == ["the session"]


def test_a_session_that_the_reader_finds_itself(library):
    assert init("orders", "--reader", "acmelake.optional") == 0
    import acmelake

    assert acmelake.SESSIONS == [None]


def test_a_reader_that_takes_locations(library):
    assert init("/lake/77-12/orders", "--reader", "acmelake.by_location") == 0
    assert dsc.load_contract("x.odcs.yaml").tables["orders"].locations == ("/lake/77-12/orders",)


def test_a_method(library):
    assert init("orders", "--reader", "acmelake.Client.read") == 0


def test_again_and_with_diff(library, capsys):
    names = "orders", "customers=gold.customers-v2", "--reader", "acmelake.read_table"
    init(*names)
    capsys.readouterr()
    assert init(*names) == 0
    assert "nothing changed" in capsys.readouterr().out
    assert init(*names, "--diff") == 0
    import acmelake

    del acmelake.TABLES["orders"].schema.fields[1]
    acmelake.TABLES["orders"].schema.names.remove("price")
    assert init(*names, "--diff") == 1
    assert "orders.price: removed" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("reader", "table", "message"),
    [
        ("acmelake.nothing", "orders", "acmelake.nothing"),
        ("nolibrary.read", "orders", "nolibrary"),
        ("read_table", "orders", "module.function"),
        ("acmelake.read_table", "nope", "nope"),
        ("acmelake.no_frame", "orders", "returned int, not a DataFrame"),
    ],
)
def test_what_goes_wrong_is_said(library, capsys, reader, table, message):
    assert init(table, "--reader", reader) == 2
    assert message in capsys.readouterr().err
    assert not (library / "x.odcs.yaml").exists()


def test_a_reader_needs_names(library, capsys):
    assert init("gold.customers-v2", "--reader", "acmelake.read_table") == 2
    assert "NAME=gold.customers-v2" in capsys.readouterr().err
    assert init("/lake/orders", "--reader", "acmelake.by_location") == 0
    capsys.readouterr()
    assert init("--reader", "acmelake.by_location") == 2
    assert "name at least one table" in capsys.readouterr().err
