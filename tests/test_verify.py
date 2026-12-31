"""`init --diff`, `init --test-keys` and `verify`, on small Delta tables with planted faults."""

import datetime
import json

import pytest
from arro3.core import Array, DataType, Table
from deltalake import DeltaTable, Field, Schema, write_deltalake

import dazsqlcheck as dsc
from dazsqlcheck.cli import main
from dazsqlcheck.contract import Contract, describe
from dazsqlcheck.verify import try_candidates, verify_contract

LONG, TEXT = DataType.int64(), DataType.string()


def put(path, **columns):
    """Write a Delta table: each column is a list of numbers or of text."""
    arrays = {
        name: Array(values, TEXT if any(isinstance(v, str) for v in values) else LONG)
        for name, values in columns.items()
    }
    write_deltalake(str(path), Table.from_pydict(arrays), mode="overwrite", schema_mode="overwrite")


@pytest.fixture
def store(tmp_path):
    root = tmp_path / "lake"
    put(root / "customers", customer_id=[1, 2, 3], country=["PT", None, "PT"])
    put(root / "orders", order_id=[10, 11, 12], customer_id=[1, 1, 3], amount=[5, 5, 5])
    put(root / "order_items", order_id=[10, 10, 11], line_no=[1, 2, 1])
    return root


@pytest.fixture
def file(store, tmp_path):
    file = tmp_path / "shop.odcs.yaml"
    names = ("customers", "orders", "order_items")
    contract, _ = dsc.init_contract([str(store / name) for name in names], file)
    contract.set_key("customers", "customer_id")
    contract.set_key("orders", "order_id")
    contract.set_key("order_items", "order_id", "line_no")
    contract.relate("orders.customer_id", "customers.customer_id")
    contract.relate("order_items.order_id", "orders.order_id")
    contract.save()
    return file


def verdicts(evidence):
    return {item.about: item.verdict for item in evidence}


def problems(file, **options):
    _, evidence = verify_contract(file, **options)
    return {item.about: item.problems for item in evidence if item.verdict == "fails"}


# verify


def test_what_holds(file):
    _, evidence = verify_contract(file)
    assert verdicts(evidence) == {
        "customers: key customer_id": "holds",
        "orders: key order_id": "holds",
        "order_items: key order_id, line_no": "holds",
        "orders.customer_id -> customers.customer_id": "holds",
        "order_items.order_id -> orders.order_id": "holds",
    }
    assert [item.rows for item in evidence] == [3, 3, 3, 3, 3]


def test_a_repeated_key(store, file):
    put(store / "order_items", order_id=[10, 10, 11, 11, 11], line_no=[1, 1, 1, 1, 1])
    assert problems(file) == {
        "order_items: key order_id, line_no": ("2 values in 5 rows, such as 11, 1",),
    }


def test_null_in_a_key(store, file):
    put(store / "orders", order_id=[10, 11, None, None], customer_id=[1, 1, 3, 3], amount=[1] * 4)
    assert problems(file) == {"orders: key order_id": ("NULL in 2 rows",)}


def test_orphans(store, file):
    put(store / "orders", order_id=[10, 11, 12, 13], customer_id=[7, 7, 1, None], amount=[1] * 4)
    assert problems(file) == {
        "orders.customer_id -> customers.customer_id": ("no match for 2 of 3 rows, such as 7",),
    }
    assert problems(file, allow_orphans=True) == {}


def test_a_relationship_that_never_matches_is_wrong(store, file):
    put(store / "orders", order_id=[10, 11], customer_id=[7, 8], amount=[1, 1])
    assert list(problems(file, allow_orphans=True)) == [
        "orders.customer_id -> customers.customer_id"
    ]


def test_a_relationship_of_two_columns_matches_as_a_pair(store, file):
    put(store / "parcels", order_id=[10, 11, 11, None], line_no=[2, 1, 2, 9])
    contract, _ = dsc.init_contract([str(store / "parcels")], file)
    contract.relate(
        ["parcels.order_id", "parcels.line_no"], ["order_items.order_id", "order_items.line_no"]
    )
    contract.save()
    assert list(problems(file).values()) == [("no match for 1 of 3 rows, such as 11, 2",)]


def test_null_where_the_contract_says_required(store, file):
    text = file.read_text(encoding="utf-8")
    old = "- name: country\n        physicalType: string\n"
    assert text.count(old) == 1
    file.write_text(text.replace(old, old + "        required: true\n"), encoding="utf-8")
    assert problems(file) == {"customers.country: required": ("NULL in 1 row",)}


def test_a_key_that_may_be_null_may_repeat_null(store, file):
    text = file.read_text(encoding="utf-8")
    old = "- name: country\n        physicalType: string\n"
    file.write_text(text.replace(old, old + "        unique: true\n"), encoding="utf-8")
    assert problems(file) == {"customers: key country": ("1 value in 2 rows, such as PT",)}
    put(store / "customers", customer_id=[1, 2, 3], country=["PT", None, None])
    assert problems(file) == {}


def test_names_with_quotes_and_another_case(store, file, tmp_path):
    put(store / "odd", **{'the "id"': [1, 1]})
    contract, _ = dsc.init_contract([str(store / "odd")], file)
    contract.set_key("odd", 'the "id"')
    contract.save()
    text = file.read_text(encoding="utf-8").replace('the "id"', 'THE "id"')
    file.write_text(text, encoding="utf-8")
    assert problems(file) == {'odd: key THE "id"': ("1 value in 2 rows, such as 1",)}


def test_what_cannot_be_read_is_not_a_pass(store, file):
    (store / "customers").rename(store / "gone")
    contract, evidence = verify_contract(file)
    found = verdicts(evidence)
    assert found["customers: key customer_id"] == "not tested"
    assert found["orders.customer_id -> customers.customer_id"] == "not tested"
    assert found["orders: key order_id"] == "holds"
    assert contract.verified is None


def test_a_column_that_has_gone_is_not_a_pass(store, file):
    put(store / "customers", country=["PT"])
    _, evidence = verify_contract(file)
    item = next(item for item in evidence if item.about == "customers: key customer_id")
    assert item.verdict == "not tested"
    assert "customer_id" in item.problems[0]


def test_tables_without_a_location_or_that_a_function_returns(file, tmp_path):
    text = file.read_text(encoding="utf-8")
    text += (
        "  - name: elsewhere\n    properties: [{name: k, physicalType: int, primaryKey: true}]\n"
        "  - name: totals\n    physicalType: function\n"
        "    properties: [{name: k, physicalType: int, primaryKey: true}]\n"
    )
    file.write_text(text, encoding="utf-8")
    _, evidence = verify_contract(file)
    found = verdicts(evidence)
    assert found["elsewhere: key k"] == "not tested"
    assert "gives no location of elsewhere" in str(evidence)
    assert "totals: key k" not in found


def test_what_a_function_returns_is_no_matter_of_the_data(file):
    contract, _ = verify_contract(file)
    totals = dsc.Table("totals", (dsc.Column("k", "bigint", False),), (dsc.Key(("k",), True),))
    entry = describe(totals) + "        relationships:\n"
    entry += "          - {type: foreignKey, to: customers.customer_id}\n"
    text = contract.text().replace("customProperties:\n  - property: dazs", entry + "\\g", 1)
    contract = Contract(text.replace("\\g", "customProperties:\n  - property: dazs"))
    assert [str(link) for link in contract.relationships][-1] == "totals.k -> customers.customer_id"
    assert contract.verified.current
    contract.save(file)
    _, evidence = verify_contract(file)
    assert not [item for item in evidence if "totals" in item.about]


def test_a_nullable_column_of_a_key_is_tested_too(store, file):
    # `unique` and `required` on one column: the key covers it.
    text = file.read_text(encoding="utf-8")
    old = "- name: country\n        physicalType: string\n"
    file.write_text(text.replace(old, old + "        unique: true\n"), encoding="utf-8")
    assert "customers.country: required" not in verdicts(verify_contract(file)[1])
    more = "        unique: true\n        required: true\n"
    file.write_text(text.replace(old, old + more), encoding="utf-8")
    found = verdicts(verify_contract(file)[1])
    assert found["customers: key country"] == "fails"
    assert "customers.country: required" not in found


def test_a_required_column_of_a_key_that_may_be_null(store, file):
    # Such a key says nothing of its NULLs, so the required column is tested by itself.
    text = file.read_text(encoding="utf-8")
    old = "- name: customer_id\n        physicalType: bigint\n        relationships"
    assert text.count(old) == 1
    text = text.replace(old, old.replace("bigint\n", "bigint\n        required: true\n"))
    rule = "{metric: duplicateValues, mustBe: 0, arguments: {properties: [customer_id, amount]}}"
    text = text.replace("  - name: orders\n", f"  - name: orders\n    quality: [{rule}]\n")
    file.write_text(text, encoding="utf-8")
    put(store / "orders", order_id=[1, 2, 3], customer_id=[1, 1, None], amount=[1, 2, 3])
    assert problems(file) == {
        "orders.customer_id: required": ("NULL in 1 row",),
        "order_items.order_id -> orders.order_id": ("no match for 3 of 3 rows, such as 11",),
    }


def test_what_the_store_enforces_is_not_read(store, file):
    fields = [Field("id", "long", nullable=False), Field("size", "long", nullable=False)]
    DeltaTable.create(str(store / "boxes"), Schema(fields))
    dsc.init_contract([str(store / "boxes")], file)
    assert not [item for item in verify_contract(file)[1] if "boxes" in item.about]


def test_a_sample_of_no_rows(file):
    with pytest.raises(ValueError, match="at least one row"):
        verify_contract(file, sample=0)


def test_another_location(store, file, tmp_path):
    put(tmp_path / "dev" / "orders", order_id=[1, 1], customer_id=[1, 1], amount=[1, 1])
    assert list(problems(file, locations={"orders": str(tmp_path / "dev" / "orders")})) == [
        "orders: key order_id",
        "order_items.order_id -> orders.order_id",
    ]
    with pytest.raises(dsc.ContractError, match="no table ordres"):
        verify_contract(file, locations={"ordres": "x"})


def test_deleted_rows_do_not_count(store, file):
    put(store / "orders", order_id=[10, 11, 12, 12], customer_id=[1, 1, 3, 9], amount=[1, 1, 1, 2])
    assert problems(file)
    DeltaTable(str(store / "orders")).delete("amount = 2")
    assert problems(file) == {}


# The date


def test_the_date_is_recorded_once_and_changes_nothing_else(file, odcs_errors):
    before = file.read_text(encoding="utf-8")
    contract, _ = verify_contract(file)
    today = datetime.date.today().isoformat()
    assert (contract.verified.date, contract.verified.current) == (today, True)
    after = file.read_text(encoding="utf-8")
    assert after.startswith(before)
    assert odcs_errors(after) == []
    verify_contract(file)
    assert file.read_text(encoding="utf-8") == after
    assert dsc.load_contract(file).verified == contract.verified
    assert not contract.record_verified(today)
    assert contract.record_verified("2030-01-01")  # in place of the other
    assert contract.text().count("dazsqlcheckVerified") == 1
    assert contract.verified.date == "2030-01-01"


@pytest.mark.parametrize("fault", ["fails", "sample"])
def test_no_date_without_a_full_pass(store, file, fault):
    if fault == "fails":
        put(store / "orders", order_id=[1, 1], customer_id=[1, 1], amount=[1, 1])
    before = file.read_bytes()
    verify_contract(file, sample=100 if fault == "sample" else None)
    assert file.read_bytes() == before


def test_an_old_date_stays_when_a_key_fails(store, file):
    verify_contract(file)
    before = file.read_bytes()
    put(store / "customers", customer_id=[1, 1, 3], country=["PT", "PT", "PT"])
    verify_contract(file)
    assert file.read_bytes() == before


@pytest.mark.parametrize("change", ["key", "relationship", "required", "nothing"])
def test_a_change_after_the_date_is_told(store, file, change):
    contract, _ = verify_contract(file)
    if change == "key":
        contract.set_key("order_items", "line_no")
    elif change == "relationship":
        contract.relate("customers.customer_id", "orders.order_id")
    elif change == "required":
        old = "- name: country\n        physicalType: string\n"
        contract = Contract(contract.text().replace(old, old + "        required: true\n"))
    else:
        contract.put_table("customers", str(store / "customers"), [
            *contract.tables["customers"].columns, dsc.Column("vip", "boolean")
        ])  # fmt: skip
    assert contract.verified.current is (change == "nothing")


JOB = """
def f(orders: DataFrame):
    return orders.groupBy("order_id").agg(F.sum("amount").alias("total"))
"""


def test_the_report_says_when(job, contract):
    report = job(JOB, key="order_id")
    assert "never tested on the data" in str(report)
    report.assert_ok()
    contract.record_verified("2026-12-01")
    import jobs

    report = dsc.check(jobs.f, contract, key="order_id")
    assert "contract, tested on the data on 2026-12-01." in str(report)
    report.assert_ok()
    contract.set_key("parcels", "order_id")
    report = dsc.check(jobs.f, contract, key="order_id")
    assert "have changed since they were tested on the data on 2026-12-01" in str(report)
    report.assert_ok()


def test_the_report_of_infer_says_when_too(job, contract):
    keyed = '-> Annotated[DataFrame, "key:order_id"]:'
    job(JOB.replace("DataFrame):", f"DataFrame) {keyed}")).assert_ok()
    contract.record_verified("2026-12-01")
    _, report = dsc.infer("jobs:f", contract)
    assert "on 2026-12-01" in str(report)
    report.assert_ok()


# A sample


def test_a_sample_refutes_and_never_supports(store, file):
    _, evidence = verify_contract(file, sample=2)
    assert set(verdicts(evidence).values()) == {"not refuted"}
    put(store / "orders", order_id=[1, 1, 1, 1], customer_id=[1, 1, 1, 1], amount=[1] * 4)
    _, evidence = verify_contract(file, sample=2)
    assert verdicts(evidence)["orders: key order_id"] == "fails"
    assert next(i for i in evidence if i.about == "orders: key order_id").rows == 2


def test_a_sample_takes_every_row_of_the_table_pointed_at(store, file):
    put(store / "customers", customer_id=list(range(50)), country=["PT"] * 50)
    put(store / "orders", order_id=[10, 11], customer_id=[49, 48], amount=[1, 1])
    _, evidence = verify_contract(file, sample=2)
    assert verdicts(evidence)["orders.customer_id -> customers.customer_id"] == "not refuted"


# Candidates


@pytest.fixture
def draft(store, tmp_path):
    names = ("customers", "orders", "order_items")
    return dsc.init_contract([str(store / n) for n in names], tmp_path / "draft.odcs.yaml")[0]


def test_candidates_are_tested(draft):
    assert verdicts(try_candidates(draft)) == {
        "customers: key customer_id": "holds",
        "orders: key order_id": "holds",
        "orders.customer_id -> customers.customer_id": "holds",
        "order_items.order_id -> orders.order_id": "holds",
    }
    assert draft.tables["orders"].keys == ()  # nothing is declared unseen


def test_a_relationship_needs_a_key_that_holds(store, draft):
    put(store / "customers", customer_id=[1, 1, 3], country=["PT", "PT", "PT"])
    found = verdicts(try_candidates(draft))
    assert found["customers: key customer_id"] == "fails"
    assert "orders.customer_id -> customers.customer_id" not in found


# The command line


def run(capsys, *arguments):
    code = main([str(a) for a in arguments])
    return code, *capsys.readouterr()


def test_verify_on_the_command_line(store, file, capsys):
    code, out, _ = run(capsys, "verify", "-c", file)
    assert code == 0
    assert "holds" in out and "orders: key order_id" in out and f"recorded in {file}" in out
    put(store / "orders", order_id=[1, 1], customer_id=[1, 9], amount=[1, 1])
    code, out, _ = run(capsys, "verify", "-c", file)
    assert code == 1
    assert "1 value in 2 rows, such as 1" in out
    assert "recorded" not in out
    code, out, _ = run(capsys, "verify", "-c", file, "--sample", 1)
    assert "a sample cannot show that a key holds" in out


def test_options_that_do_not_go_together(store, file, capsys):
    assert "--test-keys" in run(capsys, "init", "-o", file, "--sample")[2]
    assert "verify" in run(capsys, "init", "-o", file, "--diff", "--test-keys")[2]
    assert "NAME=PATH" in run(capsys, "verify", "-c", file, store / "orders")[2]


def test_what_was_not_tested_fails_the_command(store, file, capsys):
    (store / "customers").rename(store / "gone")
    code, out, _ = run(capsys, "verify", "-c", file)
    assert code == 1
    assert "2 of 5 failed or could not be tested" in out


@pytest.mark.parametrize("answer", ["y", "n"])
def test_a_relationship_with_orphans_is_for_a_person_to_judge(
    store, tmp_path, capsys, monkeypatch, answer
):
    put(store / "orders", order_id=[1, 2], customer_id=[1, 9], amount=[1, 1])
    monkeypatch.setattr("sys.stdin.isatty", lambda: True, raising=False)
    monkeypatch.setattr("builtins.input", lambda text: answer if "->" in text else "y")
    file = tmp_path / "x.odcs.yaml"
    _, out, _ = run(
        capsys, "init", store / "customers", store / "orders", "-o", file, "--test-keys"
    )
    assert "no match for 1 of 2 rows, such as 9" in out
    assert len(dsc.load_contract(file).relationships) == (answer == "y")


def test_verify_with_nothing_declared(tmp_path, store, capsys):
    file = tmp_path / "x.odcs.yaml"
    dsc.init_contract([str(store / "customers")], file)
    code, _, err = run(capsys, "verify", "-c", file)
    assert code == 2
    assert "nothing to test" in err


def test_more_than_one_location_is_told(store, file, capsys):
    location = str(store / "orders")
    text = file.read_text(encoding="utf-8")
    old = f"value: {location}\n"
    assert text.count(old) == 1
    text = text.replace(old, f"value: [{json.dumps(location)}, /prod/orders]\n")
    file.write_text(text, encoding="utf-8")
    code, out, _ = run(capsys, "verify", "-c", file)
    assert code == 0
    assert f"orders was read at {location}, and not at /prod/orders" in out
    assert "was read at" not in run(capsys, "verify", "-c", file, f"orders={location}")[1]


@pytest.mark.parametrize("answers", ["yn", "ny", "yy"])
def test_each_candidate_is_accepted_or_not(store, tmp_path, capsys, monkeypatch, answers):
    file = tmp_path / "x.odcs.yaml"
    left = iter(answers)
    monkeypatch.setattr("sys.stdin.isatty", lambda: True, raising=False)
    asked = []
    monkeypatch.setattr("builtins.input", lambda text: asked.append(text) or next(left))
    put(store / "orders", order_id=[1, 1], customer_id=[1, 9], amount=[1, 1])
    paths = [store / "customers", store / "orders"]
    code, out, _ = run(capsys, "init", *paths, "-o", file, "--test-keys")
    assert code == 0
    assert "1 value in 2 rows, such as 1" in out  # orders, which is not offered
    contract = dsc.load_contract(file)
    assert contract.tables["orders"].keys == ()
    assert len(contract.tables["customers"].keys) == (answers[0] == "y")
    assert len(contract.relationships) == (answers == "yy")
    # A relationship to a key that was turned down cannot be declared, so it is not asked.
    assert len(asked) == (2 if answers[0] == "y" else 1)


def test_candidates_without_a_terminal(store, tmp_path, capsys, monkeypatch):
    monkeypatch.setattr("sys.stdin.isatty", lambda: False, raising=False)
    file = tmp_path / "x.odcs.yaml"
    paths = [store / "customers", store / "orders"]
    code, out, _ = run(capsys, "init", *paths, "-o", file, "--test-keys")
    assert code == 0
    assert 'contract.set_key("orders", "order_id")' in out
    assert dsc.load_contract(file).tables["orders"].keys == ()


# init --diff


def retype(store):
    DeltaTable.create(
        str(store / "orders"),
        Schema(
            [
                Field("order_id", "string", nullable=False),
                Field("amount", "long"),
                Field("channel", "string"),
            ]
        ),
        mode="overwrite",
    )


def test_diff(store, file, capsys):
    before = file.read_bytes()
    assert run(capsys, "init", "--diff", "-o", file) == (0, "no difference\n", "")
    retype(store)
    code, out, _ = run(capsys, "init", "--diff", "-o", file)
    assert code == 1
    assert out.splitlines() == [
        "orders.customer_id: removed (relationship orders.customer_id -> customers.customer_id)",
        "orders.order_id: bigint -> string",
        "orders.channel: added, string",
    ]
    assert file.read_bytes() == before


def test_diff_of_named_tables(store, file, tmp_path, capsys):
    retype(store)
    assert run(capsys, "init", store / "customers", "--diff", "-o", file)[0] == 0
    put(store / "new", a=[1])
    code, out, _ = run(capsys, "init", store / "new", "--diff", "-o", file)
    assert (code, out) == (1, "new: not in the contract\n")
    code, _, err = run(capsys, "init", "--diff", "-o", tmp_path / "none.yaml")
    assert code == 2
    assert "no contract" in err
    assert not (tmp_path / "none.yaml").exists()


def test_diff_of_a_table_that_is_gone(store, file, capsys):
    (store / "orders").rename(store / "gone")
    code, _, err = run(capsys, "init", "--diff", "-o", file)
    assert code == 2
    assert "orders" in err


def test_a_column_that_the_store_now_enforces(store, file, capsys):
    fields = [Field("customer_id", "long"), Field("country", "string", nullable=False)]
    DeltaTable.create(str(store / "customers"), Schema(fields), mode="overwrite")
    code, out, _ = run(capsys, "init", "--diff", "-o", file)
    assert (code, out) == (1, "customers.country: now required\n")
    assert run(capsys, "init", "-o", file)[0] == 0
    assert not dsc.load_contract(file).tables["customers"].column("country").nullable
    assert run(capsys, "init", "--diff", "-o", file)[0] == 0


def test_tables_without_a_location_are_left_out(file, capsys):
    text = file.read_text(encoding="utf-8")
    text += "  - name: elsewhere\n    properties: [{name: k, physicalType: int}]\n"
    file.write_text(text, encoding="utf-8")
    assert run(capsys, "init", "--diff", "-o", file)[0] == 0


def test_init_without_tables_takes_those_of_the_contract(store, file, capsys):
    put(store / "customers", customer_id=[1], country=["PT"], vip=[1])
    code, out, _ = run(capsys, "init", "-o", file)
    assert code == 0
    assert "customers.vip: added, bigint" in out
