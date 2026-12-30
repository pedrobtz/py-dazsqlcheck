import re

import pytest

from dazsqlcheck import Column, Contract, ContractError, Key, Relationship, load_contract

HEAD = "apiVersion: v3.2.0\nkind: DataContract\nid: shop\nversion: 1.0.0\nstatus: active\n"

SHOP = (
    HEAD
    + """\
schema:
  - name: customers
    properties:
      - name: customer_id
        physicalType: bigint
        primaryKey: true
      - name: email
        physicalType: string
  # confirmed with finance
  - name: orders
    description: "One row per order"   # quoted on purpose
    properties:
      - name: order_id
        physicalType: bigint
      - name: customer_id
        physicalType: int
      - name: note
        physicalType: string
  - name: items
    properties:
      - name: order_id
        physicalType: bigint
      - name: line_no
        physicalType: int
  - name: parcels
    properties:
      - name: order_id
        physicalType: bigint
      - name: line
        physicalType: int
"""
)


def added(before, after):
    """The lines a change added, after checking that it took none away."""
    old, new = before.splitlines(), after.splitlines()
    result = []
    for line in new:
        if old and old[0] == line:
            old.pop(0)
        else:
            result.append(line.strip())
    assert old == []
    return result


def test_set_key_and_relate_change_nothing_else(odcs_errors):
    contract = Contract(SHOP)
    contract.set_key("orders", "order_id")
    contract.relate("orders.customer_id", "customers.customer_id")
    assert added(SHOP, contract.text()) == [
        "primaryKey: true",
        "primaryKeyPosition: 1",
        "relationships:",
        "- type: foreignKey",
        "to: customers.customer_id",
    ]
    assert contract.tables["orders"].keys == (Key(("order_id",), strict=True),)
    link = Relationship("orders", ("customer_id",), "customers", ("customer_id",))
    assert contract.relationships == (link,)
    assert odcs_errors(contract.text()) == []


def test_composite_key_and_relationship(odcs_errors):
    contract = Contract(SHOP)
    contract.set_key("items", "line_no", "order_id")
    contract.relate(["parcels.order_id", "parcels.line"], ["items.order_id", "items.line_no"])
    assert contract.tables["items"].keys == (Key(("line_no", "order_id"), strict=True),)
    link = Relationship("parcels", ("order_id", "line"), "items", ("order_id", "line_no"))
    assert contract.relationships == (link,)
    assert odcs_errors(contract.text()) == []


def test_set_key_replaces_the_old_key():
    contract = Contract(SHOP)
    contract.set_key("items", "order_id", "line_no")
    contract.set_key("items", "order_id")
    assert contract.tables["items"].keys == (Key(("order_id",), strict=True),)
    assert contract.text().count("primaryKeyPosition") == 1


def test_relating_twice_changes_nothing():
    contract = Contract(SHOP)
    contract.relate("orders.customer_id", "customers.customer_id")
    once = contract.text()
    contract.relate("orders.customer_id", "customers.customer_id")
    assert contract.text() == once


@pytest.mark.parametrize(
    ("left", "right", "message"),
    [
        ("orders.custmer_id", "customers.customer_id", "Did you mean customer_id"),
        ("order.customer_id", "customers.customer_id", "Did you mean orders"),
        ("orders.note", "customers.customer_id", "orders.note is string"),
        ("orders.note", "customers.email", "email is not a key of customers"),
        ("customer_id", "customers.customer_id", "table.column"),
        (["items.order_id", "items.line_no"], ["customers.customer_id"], "2 and 1"),
        (["items.order_id", "orders.order_id"], ["parcels.order_id", "parcels.line"], "one table"),
    ],
)
def test_a_wrong_relationship_raises_and_changes_nothing(left, right, message):
    contract = Contract(SHOP)
    with pytest.raises(ContractError, match=re.escape(message)):
        contract.relate(left, right)
    assert contract.text() == SHOP
    assert contract.relationships == ()


def test_a_key_that_a_relationship_needs_cannot_be_moved():
    contract = Contract(SHOP)
    contract.relate("orders.customer_id", "customers.customer_id")
    before, tables = contract.text(), contract.tables
    with pytest.raises(ContractError, match="not a key of customers"):
        contract.set_key("customers", "email")
    assert contract.text() == before
    assert contract.tables == tables


@pytest.mark.parametrize("columns", [(), ("nope",), ("order_id", "order_id")])
def test_a_wrong_key_raises(columns):
    contract = Contract(SHOP)
    with pytest.raises(ContractError):
        contract.set_key("orders", *columns)
    assert contract.text() == SHOP


STYLES = {
    "flush list": "schema:\n- name: a\n  properties:\n  - name: id\n    physicalType: int\n",
    "indented list": (
        "schema:\n  - name: a\n    properties:\n      - name: id\n        physicalType: int\n"
    ),
    "four spaces": (
        "schema:\n    -   name: a\n        properties:\n            -   name: id\n"
        "                physicalType: int\n"
    ),
}


@pytest.mark.parametrize("body", STYLES.values(), ids=STYLES)
@pytest.mark.parametrize("head", ["", "# owner: finance\n\n---\n"], ids=["plain", "prologue"])
def test_a_change_keeps_the_layout(head, body):
    long = "description:\n  purpose: " + "word " * 60 + "end\n" if "    -   " not in body else ""
    text = head + HEAD + long + body
    contract = Contract(text)
    assert contract.text() == text
    contract.set_key("a", "id")
    assert added(text, contract.text()) == ["primaryKey: true", "primaryKeyPosition: 1"]


def test_keys_written_in_other_ways():
    text = (
        HEAD
        + """\
schema:
  - name: t
    properties:
      - {name: a, physicalType: int, unique: true}
      - {name: b, physicalType: int, required: true, unique: true}
      - name: c
        physicalType: int
        quality:
          - {metric: duplicateValues, mustBe: 0}
      - name: d
        physicalType: int
        quality:
          - {metric: duplicateValues, mustBeLessThan: 5}
    quality:
      - metric: duplicateValues
        mustBe: 0
        arguments: {properties: [b, d]}
"""
    )
    assert Contract(text).tables["t"].keys == (
        Key(("a",), strict=False),
        Key(("b",), strict=True),
        Key(("c",), strict=False),
        Key(("b", "d"), strict=False),
    )


def test_references_by_id():
    text = (
        HEAD
        + """\
schema:
  - id: p
    name: parents
    properties:
      - {id: p_id, name: id, physicalType: int, primaryKey: true}
  - name: children
    properties:
      - name: parent_id
        physicalType: int
        relationships:
          - to: schema/p/properties/p_id
"""
    )
    link = Relationship("children", ("parent_id",), "parents", ("id",))
    assert Contract(text).relationships == (link,)
    with pytest.raises(ContractError, match="refers to no column"):
        Contract(text.replace("schema/p/", "schema/q/"))


def test_locations():
    text = (
        HEAD
        + """\
servers:
  - {server: dev, type: azure, location: "abfss://c@dev/gold/{model}"}
  - {server: prod, type: azure, location: "abfss://c@prod/gold/{model}"}
schema:
  - name: a
  - name: b
    customProperties:
      - {property: location, value: [/one, /two]}
"""
    )
    tables = Contract(text).tables
    assert tables["a"].locations == ("abfss://c@dev/gold/a", "abfss://c@prod/gold/a")
    assert tables["b"].locations == ("/one", "/two")


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("a: [1", "not valid YAML"),
        ("a: 1\na: 2\n", "not valid YAML"),
        ("", "not an ODCS contract"),
        ("- 1\n", "not an ODCS contract"),
        (HEAD.replace("v3.2.0", "v2.2.2"), "only v3"),
        (HEAD + "schema: 3\n", "list of mappings"),
        (HEAD + "schema:\n  - name: a\n  - name: a\n", "two tables"),
        (HEAD + "schema:\n  - name: a\n    properties: [{name: x}, {name: X}]\n", "two columns"),
        (HEAD + "schema:\n  - properties: []\n", "no name"),
        (
            SHOP.replace(
                "- name: note", "- relationships: [{to: customers.email}]\n        name: n"
            ),
            "not a key",
        ),
    ],
)
def test_an_invalid_contract_raises(text, message):
    with pytest.raises(ContractError, match=message):
        Contract(text)


def test_save_and_load(tmp_path):
    path = tmp_path / "new" / "shop.odcs.yaml"
    contract = Contract.new("shop", path)
    contract.put_table("prices", "/lake/prices", [Column("café", "string")])
    contract.save()
    assert load_contract(path).tables == contract.tables
    assert "café".encode() in path.read_bytes()
    assert b"\r" not in path.read_bytes()
    assert [p.name for p in path.parent.iterdir()] == ["shop.odcs.yaml"]


def test_windows_line_endings_stay(tmp_path):
    path = tmp_path / "shop.odcs.yaml"
    path.write_bytes(SHOP.replace("\n", "\r\n").encode())
    contract = load_contract(path)
    contract.save()
    assert path.read_bytes() == SHOP.replace("\n", "\r\n").encode()


def test_a_long_contract_keeps_its_layout():
    # The layout is found from a part of the file. That part must be one with lists in it.
    text = HEAD + "description:\n  purpose: |\n" + "    a line\n" * 300 + STYLES["flush list"]
    contract = Contract(text)
    contract.set_key("a", "id")
    assert added(text, contract.text()) == ["primaryKey: true", "primaryKeyPosition: 1"]


def test_errors_name_the_file(tmp_path):
    path = tmp_path / "bad.yaml"
    with pytest.raises(ContractError, match=r"no contract at .*bad\.yaml"):
        load_contract(path)
    path.write_text("a: 1\n", encoding="utf-8")
    with pytest.raises(ContractError, match=r"bad\.yaml: not an ODCS"):
        load_contract(path)
    with pytest.raises(ContractError, match="path"):
        Contract(SHOP).save()


def test_part_of_a_key_is_not_a_key():
    contract = Contract(SHOP)
    contract.set_key("items", "order_id", "line_no")
    with pytest.raises(ContractError, match="order_id is not a key of items"):
        contract.relate("parcels.order_id", "items.order_id")


def test_a_table_that_is_not_valid_is_not_added():
    contract = Contract(SHOP)
    with pytest.raises(ContractError, match="two columns"):
        contract.put_table("t", "/t", [Column("a", "int"), Column("A", "int")])
    assert contract.text() == SHOP
    assert "t" not in contract.tables


def test_not_null_in_the_store_is_added_to_the_contract():
    contract = Contract.new("x")
    contract.put_table("t", "/t", [Column("a", "int")])
    changes = contract.put_table("t", "/t", [Column("a", "int", nullable=False)])
    assert changes == ["t.a: now required"]
    assert contract.tables["t"].columns == (Column("a", "int", nullable=False),)


NAMES = (
    HEAD
    + """\
servers:
  - {server: dbx, type: databricks, catalog: main, schema: sales}
schema:
  - name: orders
    physicalName: orders_v2
    customProperties:
      - {property: aliases, value: [gold.orders]}
  - name: customers
    customProperties:
      - {property: aliases, value: crm}
"""
)


@pytest.mark.parametrize(
    ("name", "table"),
    [
        ("orders", "orders"),
        ("ORDERS", "orders"),
        ("orders_v2", "orders"),
        ("gold.orders", "orders"),
        ("`gold`.`orders`", "orders"),
        ("main.sales.orders_v2", "orders"),
        ("sales.customers", "customers"),
        ("crm", "customers"),
        ("dev.sales.customers", None),
        ("silver.orders", None),
    ],
)
def test_the_names_a_table_is_known_by(name, table):
    found = Contract(NAMES).find_table(name)
    assert (found.name if found else None) == table


def test_a_name_that_two_tables_claim_is_refused():
    with pytest.raises(ContractError, match=r"orders.*customers|customers.*orders"):
        Contract(NAMES.replace("value: crm", "value: gold.orders"))


@pytest.mark.parametrize("path", ["abfss://c@a/x/orders", "abfss://c@a/x/orders/"])
def test_a_table_is_found_by_its_location(path):
    text = NAMES.replace("type: databricks", "type: azure, location: 'abfss://c@a/x/{model}/'")
    contract = Contract(text)
    assert contract.find_location(path).name == "orders"
    assert contract.find_location("abfss://c@a/x/nope") is None
