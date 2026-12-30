import sys

import pytest
from deltalake import DeltaTable, Field, Schema

from dazsqlcheck import (
    Column,
    ContractError,
    Key,
    StoreError,
    init_contract,
    load_contract,
)
from dazsqlcheck.cli import main
from dazsqlcheck.delta import _sign_in, read_columns
from dazsqlcheck.init import name_tables, suggest


def paths(lake):
    return [str(lake / name) for name in ("customers", "orders", "order_items")]


def test_init_writes_a_valid_contract(lake, tmp_path, odcs_errors):
    file = tmp_path / "shop.odcs.yaml"
    _, changes = init_contract(paths(lake), file)
    assert odcs_errors(file.read_text(encoding="utf-8")) == []
    assert changes == [
        "customers: added, 2 columns",
        "orders: added, 4 columns",
        "order_items: added, 3 columns",
    ]
    orders = load_contract(file).tables["orders"]
    assert orders.columns == (
        Column("order_id", "bigint", nullable=False),
        Column("customer_id", "bigint"),
        Column("order_date", "date"),
        Column("amount", "decimal(18,2)", nullable=False),
    )
    assert orders.locations == (str(lake / "orders"),)
    assert orders.keys == ()


def test_the_whole_first_step(lake, tmp_path, odcs_errors):
    file = tmp_path / "shop.odcs.yaml"
    contract, _ = init_contract(paths(lake), file)
    contract.set_key("customers", "customer_id")
    contract.set_key("orders", "order_id")
    contract.set_key("order_items", "order_id", "line_no")
    contract.relate("orders.customer_id", "customers.customer_id")
    contract.relate("order_items.order_id", "orders.order_id")
    contract.save()
    lake.rename(tmp_path / "gone")  # the contract is all that is left, as in CI
    loaded = load_contract(file)
    assert loaded.tables["order_items"].keys == (Key(("order_id", "line_no"), strict=True),)
    assert [str(link) for link in loaded.relationships] == [
        "orders.customer_id -> customers.customer_id",
        "order_items.order_id -> orders.order_id",
    ]
    assert odcs_errors(file.read_text(encoding="utf-8")) == []


def test_running_again_changes_nothing(lake, tmp_path):
    file = tmp_path / "shop.odcs.yaml"
    contract, _ = init_contract(paths(lake), file)
    contract.set_key("orders", "order_id")
    contract.save()
    before = file.read_bytes()
    _, changes = init_contract(paths(lake), file)
    assert changes == []
    assert file.read_bytes() == before


def replace_table(path, fields):
    DeltaTable.create(path, Schema(fields), mode="overwrite")


def test_running_again_brings_columns_up_to_date(lake, tmp_path):
    file = tmp_path / "shop.odcs.yaml"
    contract, _ = init_contract(paths(lake), file)
    contract.set_key("orders", "order_id")
    start, orders, rest = contract.text().partition("- name: orders\n")
    by_hand = (
        "- name: customer_id\n        physicalType: bigint\n"
        "        description: who paid # ask Ana\n        required: true\n"
    )
    old = "- name: customer_id\n        physicalType: bigint\n"
    assert rest.count(old) == 1
    text = start + orders + rest.replace(old, by_hand)
    file.write_text(text, encoding="utf-8")
    replace_table(
        lake / "orders",
        [
            Field("order_id", "long", nullable=False),
            Field("customer_id", "integer"),
            Field("amount", "decimal(20,2)", nullable=False),
            Field("channel", "string", nullable=False),
        ],
    )
    _, changes = init_contract([str(lake / "orders")], file)
    assert changes == [
        "orders.order_date: removed",
        "orders.customer_id: bigint -> int",
        "orders.amount: decimal(18,2) -> decimal(20,2)",
        "orders.channel: added, string",
    ]
    orders = load_contract(file).tables["orders"]
    assert orders.columns == (
        Column("order_id", "bigint", nullable=False),
        Column("customer_id", "int", nullable=False),  # declared by hand, so it stays
        Column("amount", "decimal(20,2)", nullable=False),
        Column("channel", "string", nullable=False),
    )
    assert orders.keys == (Key(("order_id",), strict=True),)
    assert "description: who paid # ask Ana" in file.read_text(encoding="utf-8")


def test_a_column_in_use_is_not_dropped(lake, tmp_path):
    file = tmp_path / "shop.odcs.yaml"
    contract, _ = init_contract(paths(lake), file)
    contract.set_key("customers", "customer_id")
    contract.relate("orders.customer_id", "customers.customer_id")
    contract.save()
    before = file.read_bytes()
    replace_table(lake / "orders", [Field("order_id", "long")])
    replace_table(lake / "customers", [Field("country", "string")])
    for name in ("orders", "customers"):
        with pytest.raises(ContractError, match=rf"{name}\.customer_id \("):
            init_contract([str(lake / name)], file)
    assert file.read_bytes() == before


def test_one_unreadable_table_writes_nothing(lake, tmp_path):
    file = tmp_path / "shop.odcs.yaml"
    with pytest.raises(StoreError) as error:
        init_contract([*paths(lake), str(lake / "nope"), str(lake / "nada")], file)
    assert "nope" in str(error.value)
    assert "nada" in str(error.value)
    assert not file.exists()


def test_the_same_name_elsewhere_is_refused(lake, tmp_path):
    file = tmp_path / "shop.odcs.yaml"
    init_contract(paths(lake), file)
    replace_table(tmp_path / "other" / "orders", [Field("x", "long")])
    with pytest.raises(ContractError, match="already in the contract"):
        init_contract([str(tmp_path / "other" / "orders")], file)


def test_a_secret_in_a_path_is_refused(tmp_path):
    file = tmp_path / "shop.odcs.yaml"
    path = "abfss://c@a.dfs.core.windows.net/gold/orders?sig=s3cret"
    with pytest.raises(ContractError) as error:
        init_contract([path], file)
    assert "s3cret" not in str(error.value)
    assert not file.exists()


def test_spark_logs(spark_log):
    def field(name, kind, nullable=True, **metadata):
        return {"name": name, "type": kind, "nullable": nullable, "metadata": metadata}

    mapped = spark_log(
        "mapped",
        [
            field(
                "id",
                "long",
                False,
                **{"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-1"},
            )
        ],
        {"minReaderVersion": 2, "minWriterVersion": 5},
        {"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "1"},
    )
    assert read_columns(mapped) == [Column("id", "bigint", nullable=False)]
    features = ["deletionVectors", "timestampNtz"]
    newer = spark_log(
        "newer",
        [
            field("at", "timestamp_ntz"),
            field("s", {"type": "struct", "fields": [field("a", "byte")]}),
        ],
        {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": features,
            "writerFeatures": features,
        },
    )
    assert read_columns(newer) == [Column("at", "timestamp_ntz"), Column("s", "struct<a:tinyint>")]


def test_names():
    base = "abfss://c@a.dfs.core.windows.net/gold"
    assert name_tables([f"{base}/orders/", f"clients={base}/customers", r"C:\lake\items"]) == {
        "orders": f"{base}/orders/",
        "clients": f"{base}/customers",
        "items": r"C:\lake\items",
    }
    with pytest.raises(ContractError, match="two tables"):
        name_tables(["/a/orders", "/b/orders"])
    for path in ("/lake/date=2026", "/lake/gold.orders"):
        with pytest.raises(ContractError, match="write NAME="):
            name_tables([path])


@pytest.mark.parametrize(
    "folder",
    ["43434-1214545", "abcdef01-2345-6789-abcd-ef0123456789", "ABCDEF0123456789abcdef0123456789"],
)
def test_an_id_is_no_name(folder):
    path = f"abfss://c@a.dfs.core.windows.net/1212-21212-1212/{folder}/"
    with pytest.raises(ContractError, match="write NAME="):
        name_tables([path])
    assert name_tables([f"orders={path}"]) == {"orders": path}


def test_suggestions_run_as_written(lake, tmp_path):
    contract, _ = init_contract(paths(lake), tmp_path / "shop.odcs.yaml")
    calls = suggest(contract)
    assert calls == [
        'contract.set_key("customers", "customer_id")',
        'contract.set_key("orders", "order_id")',
        'contract.relate("orders.customer_id", "customers.customer_id")',
        'contract.relate("order_items.order_id", "orders.order_id")',
    ]
    for call in calls:
        exec(call, {"contract": contract})
    assert suggest(contract) == []


def test_azure_sign_in(monkeypatch):
    for name in ("AZURE_STORAGE_ACCOUNT_KEY", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    azure = "abfss://c@a.dfs.core.windows.net/t"
    assert _sign_in("/lake/t") == {}
    assert _sign_in(azure) == {"azure_use_azure_cli": "true"}
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_KEY", "k")
    assert _sign_in(azure) == {}


def test_without_the_extra(monkeypatch):
    monkeypatch.setitem(sys.modules, "deltalake", None)
    with pytest.raises(StoreError, match=r"dazsqlcheck\[init\]"):
        read_columns("/lake/t")


def test_command_line(lake, tmp_path, capsys):
    file = tmp_path / "shop.odcs.yaml"
    assert main(["init", *paths(lake), "-o", str(file)]) == 0
    out = capsys.readouterr().out
    assert "orders: added, 4 columns" in out
    assert 'contract.relate("orders.customer_id", "customers.customer_id")' in out
    assert list(load_contract(file).tables) == ["customers", "orders", "order_items"]
    assert main(["init", str(lake / "nope"), "-o", str(file)]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "nope" in captured.err
