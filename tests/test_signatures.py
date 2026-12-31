"""What a function takes and gives: results and writes against the contract, and chains."""

import pytest
import shop
from shop import rules

import dazsqlcheck as dsc
from dazsqlcheck.cli import main

TOTALS = """\
  - name: totals
    physicalType: function
    properties:
      - {name: customer_id, physicalType: bigint, primaryKey: true}
      - {name: spent, physicalType: "decimal(28,2)"}
      - {name: orders, physicalType: bigint, required: true}
"""
OTHERS = """\
  - name: maybe
    physicalType: function
    properties:
      - {name: order_id, physicalType: bigint, unique: true}
      - {name: address, physicalType: "struct<CITY:string,ZIP:string>"}
"""
PER_CUSTOMER = """
def per_customer(orders: DataFrame) -> RESULT:
    return orders.groupBy("customer_id").agg(
        F.sum("amount").alias("spent"), F.count("*").alias("orders")
    )
"""
DECLARED = PER_CUSTOMER.replace("RESULT", "Annotated[DataFrame, 'table:totals']")
PLAIN = PER_CUSTOMER.replace("RESULT", "DataFrame")
BY_COUNTRY = """
def by_country(totals: DataFrame, customers: DataFrame):
    return totals.join(customers, "customer_id").groupBy("country").agg(F.sum("spent"))
"""


@pytest.fixture(autouse=True)
def with_totals(monkeypatch):
    monkeypatch.setattr(shop, "CONTRACT", shop.CONTRACT + TOTALS + OTHERS)


# Results

RESULTS = {
    "as declared": ("", []),
    "a column less": (".drop('spent')", ["output-schema"]),
    "a column more": (".withColumn('x', F.lit(1))", ["output-schema"]),
    "another type": (".withColumn('spent', F.col('spent').cast('double'))", ["output-schema"]),
    "a narrower type": (".withColumn('orders', F.col('orders').cast('int'))", ["output-schema", "unknown"]),
    "a type that is not known": (".withColumn('spent', F.expr('spent * 1.5'))", ["unknown"]),
    "maybe NULL": (".withColumn('orders', F.expr('nullif(orders, 0)'))", ["unknown"]),
    "no longer NULL": (".withColumn('orders', F.coalesce(F.expr('nullif(orders, 0)'), F.lit(3000000000)))", []),
    "maybe NULL, or NULL": (".withColumn('orders', F.coalesce(F.expr('nullif(orders, 0)'), F.lit(None).cast('bigint')))",
                            ["unknown"]),
    "counted in a window": (".withColumn('orders', F.count('*').over(Window.partitionBy('spent')))", []),
    "of the row before": (".withColumn('orders', F.lag('orders').over(Window.orderBy('spent')))", ["unknown"]),
    "united with itself": (".unionAll(orders.groupBy('customer_id').agg(F.sum('amount').alias('spent'), "
                           "F.count('*').alias('orders')))", ["output-key"]),
}  # fmt: skip


@pytest.mark.parametrize("case", RESULTS)
def test_a_result_that_should_be_a_table(job, case):
    more, expected = RESULTS[case]
    source = PLAIN.rstrip() + more + "\n"
    report = job(source, "per_customer", returns="totals")
    assert rules(report) == expected, str(report)
    assert ("the result matches totals" in report.proven) == (not expected)
    annotated = job(DECLARED.rstrip() + more + "\n", "per_customer")
    assert annotated.findings == report.findings


def test_a_key_that_may_be_null_and_fields_in_capitals(job):
    frame = "customers.join(orders, 'customer_id', 'left').select('order_id', 'address')"
    source = f"def f(orders: DataFrame, customers: DataFrame):\n    return {frame}\n"
    assert job(source, returns="maybe").findings == ()


def test_a_table_named_in_an_annotation_that_cannot_be_evaluated(job):
    source = PLAIN.replace("-> DataFrame", "-> 'Annotated[OnlyForTypeCheckers, \"table:totals\"]'")
    report = job(source, "per_customer")
    assert report.findings == ()
    assert "the result matches totals" in report.proven


def test_an_extra_column_is_a_warning_and_a_missing_one_an_error(job):
    assert job(PLAIN.rstrip() + ".withColumn('x', F.lit(1))\n", "per_customer", returns="totals").ok
    assert not job(PLAIN.rstrip() + ".drop('spent')\n", "per_customer", returns="totals").ok


def test_names_are_compared_without_regard_to_case(job):
    source = PLAIN.replace('"spent"', '"Spent"')
    assert job(source, "per_customer", returns="totals").findings == ()


@pytest.mark.parametrize("source", [PLAIN, DECLARED.replace("totals", "nope")])
def test_a_result_that_no_table_describes(job, source):
    options = {"returns": "nope"} if source is PLAIN else {}
    assert rules(job(source, "per_customer", **options)) == ["unknown-table"]


def test_a_result_that_is_no_single_dataframe(job):
    source = "def f(orders: DataFrame):\n    return orders, orders\n"
    assert rules(job(source, returns="orders")) == ["not-checked"]


def test_returns_has_to_be_a_name(contract):
    with pytest.raises(TypeError, match="returns"):
        dsc.check("jobs:f", contract, returns=3)


# Writes

GOLD = "abfss://sales@examplelake.dfs.core.windows.net/gold"
SAME = "orders"
WRITES = {
    "the table itself": (".write.saveAsTable('orders')", SAME, []),
    "at its path": (f".write.format('delta').save('{GOLD}/orders')", "orders.drop('amount')", ["output-schema"]),
    "by its name": (".write.saveAsTable('orders')", "orders.drop('amount')", ["output-schema"]),
    "by writeTo": (".writeTo('orders').append()", "orders.drop('amount')", ["output-schema"]),
    "a table that is not declared": (".write.saveAsTable('other')", "orders.drop('amount')", []),
    "what a function gives, by name": (".write.saveAsTable('totals')", "orders", []),
    "rows twice": (".write.saveAsTable('orders')", "orders.unionAll(orders)", ["output-key"]),
    "a narrower type": (".write.saveAsTable('orders')",
                        "orders.withColumn('amount', F.lit(1))", []),
    "a wider type": (".write.saveAsTable('orders')",
                     "orders.withColumn('amount', F.col('amount').cast('decimal(20,4)'))", ["output-schema"]),
    "by place": (".write.insertInto('customers')", "customers.select(F.col('customer_id').alias('x'), F.lit('PT').alias('y'))", []),
    "by place, turned round": (".write.insertInto('customers')", "customers.select('country', 'customer_id')",
                               ["output-schema", "output-schema", "unknown", "output-key"]),
    "by place, too few": (".write.insertInto('customers')", "customers.select('customer_id')", ["output-schema"]),
}  # fmt: skip


@pytest.mark.parametrize("case", WRITES)
def test_what_is_written_to_a_table_of_the_contract(job, case):
    write, frame, expected = WRITES[case]
    source = f"def f(orders: DataFrame, customers: DataFrame):\n    x = {frame}\n    x{write}\n"
    report = job(source)
    assert rules(report) == expected, str(report)
    if expected:
        assert report.findings[0].line == 7


INSERTS = {
    "INSERT INTO customers SELECT customer_id, 'PT' FROM orders": ["output-key"],
    "INSERT INTO customers SELECT 'PT', customer_id FROM customers": [
        "output-schema", "output-schema", "output-key"],
    "INSERT INTO customers (country, customer_id) SELECT 'PT', customer_id FROM customers": [],
    "INSERT INTO customers BY NAME SELECT 'PT' AS country, customer_id FROM customers": [],
    "INSERT INTO customers PARTITION (country = 'PT') SELECT customer_id FROM customers": ["unknown"],
    "INSERT INTO customers SELECT customer_id FROM customers": ["output-schema"],
}  # fmt: skip


@pytest.mark.parametrize("text", INSERTS)
def test_an_insert_in_sql(job, text):
    report = job(f'def f(spark: SparkSession):\n    spark.sql("""{text}""")\n')
    assert rules(report) == INSERTS[text], str(report)


def test_a_write_to_a_place_that_the_test_names(job):
    source = "def f(orders: DataFrame):\n    orders.drop('amount').write.save('/tmp/staging')\n"
    assert job(source).findings == ()
    assert rules(job(source, writes={"/tmp/staging": "orders"})) == ["output-schema"]
    assert rules(job(source, writes={"/tmp/elsewhere": "orders"})) == ["not-checked"]
    assert rules(job(source, writes={"/tmp/staging": "nope"})) == ["unknown-table"]


# Chains


def test_what_a_function_declares_is_what_the_next_one_gets(job):
    # It gives no such column, and declares it. Its own check says so, and not that of the next.
    wrong = DECLARED.replace('"spent"', '"paid"') + BY_COUNTRY
    report = job(wrong, "by_country", totals="jobs:per_customer", allow={"undeclared-join": "x"})
    assert report.ok, str(report)
    assert "totals <- jobs:per_customer (declared as totals)" in report.bindings


def test_what_a_function_gives_is_passed_on(job):
    report = job(PLAIN + BY_COUNTRY, "by_country", totals="jobs:per_customer")
    assert report.findings == (), str(report)  # `customer_id` still points at `customers`
    assert "as it is now" in report.bindings[0]
    wrong = PLAIN.replace('"spent"', '"paid"') + BY_COUNTRY
    assert rules(job(wrong, "by_country", totals="jobs:per_customer")) == ["unknown-column"]


def test_findings_of_a_function_before_are_its_own(job):
    body = "    orders = orders.crossJoin(orders.select(F.col('amount').alias('b')))\n    return orders."
    source = PLAIN.replace("    return orders.", body) + BY_COUNTRY
    assert "many-to-many" in rules(job(source, "per_customer"))
    report = job(source, "by_country", totals="jobs:per_customer")
    assert report.findings == (), str(report)


@pytest.mark.parametrize(
    "change, why",
    [
        (('"amount"', '"amuont"'), "amuont"),
        (("orders: DataFrame)", "bought: DataFrame)"), "bought"),
        (("return orders", "return 1, orders"), "no single DataFrame"),
        (("return orders", "raise SystemExit\n    return orders"), "SystemExit"),
    ],
)
def test_a_function_before_that_cannot_be_used(job, change, why):
    source = PLAIN.replace(*change) + BY_COUNTRY
    report = job(source, "by_country", totals="jobs:per_customer")
    assert rules(report) == ["not-checked"]
    assert why in str(report)


def test_what_a_function_before_does_is_no_result_of_the_next(job):
    source = PLAIN.replace(
        "return orders", "return orders.join(orders.select('order_id'), 'order_id')"
    )
    source += "\ndef by_country(totals: DataFrame):\n    pass\n"
    assert rules(job(source, "by_country", totals="jobs:per_customer")) == ["not-checked"]


def test_a_function_itself_can_be_given(job, tmp_path, monkeypatch):
    (tmp_path / "steps.py").write_text(shop.IMPORTS + PLAIN, encoding="utf-8")
    (tmp_path / "later.py").write_text(shop.IMPORTS + BY_COUNTRY, encoding="utf-8")
    import importlib

    steps, later = map(importlib.import_module, ("steps", "later"))
    report = dsc.check(later.by_country, dsc.Contract(shop.CONTRACT), totals=steps.per_customer)
    assert report.findings == (), str(report)


def test_a_binding_that_is_no_table_and_no_function(contract):
    with pytest.raises(TypeError, match="orders"):
        dsc.check("jobs:f", contract, orders=3)


def test_what_a_function_gives_cannot_be_read_by_name(job):
    for body in (
        f"spark.read.load('{GOLD}/totals')",
        "spark.table('totals')",
        "spark.sql('SELECT * FROM totals')",
    ):
        assert rules(job(f"def f(spark: SparkSession):\n    return {body}\n")) == ["unknown-table"]


# What a function gives, printed


@pytest.fixture
def files(job, tmp_path):
    def write(source):
        (tmp_path / "jobs.py").write_text(shop.IMPORTS + source, encoding="utf-8")
        (tmp_path / "shop.odcs.yaml").write_text(shop.CONTRACT, encoding="utf-8")

    return write


def test_infer_prints_an_entry_that_the_function_matches(files, job, capsys, monkeypatch):
    files(PLAIN)
    done = main(["infer", "jobs:per_customer", "-c", "shop.odcs.yaml", "--name", "spending"])
    printed = capsys.readouterr().out
    assert done == 0
    assert "decimal(28,2)" in printed
    assert "primaryKey: true" in printed
    monkeypatch.setattr(shop, "CONTRACT", shop.CONTRACT + printed)
    assert job(PLAIN, "per_customer", returns="spending").findings == ()


def test_infer_takes_the_smallest_key(files, capsys):
    files(
        """
def per_customer(order_items: DataFrame):
    n = F.row_number().over(Window.partitionBy("qty").orderBy("order_id"))
    return order_items.filter("qty = 1").withColumn("n", n)
"""
    )
    assert main(["infer", "jobs:per_customer", "-c", "shop.odcs.yaml"]) == 0
    printed = capsys.readouterr().out
    assert printed.count("primaryKey: true") == 1, printed
    assert (
        "name: n\n        physicalType: int\n        required: true\n        primaryKey" in printed
    )


@pytest.mark.parametrize(
    "counted",
    [
        "F.count('*')",
        "F.coalesce(F.sum('amount'), F.lit(0))",
        "F.count('*').alias('a'), F.count('*').alias('b')",
    ],
)
def test_a_pivot_leaves_null_where_there_are_no_rows(files, capsys, counted):
    files(
        f"""
def f(orders: DataFrame):
    known = orders.filter("customer_id IS NOT NULL")
    return known.groupBy("customer_id").pivot("order_id", [1, 2]).agg({counted})
"""
    )
    assert main(["infer", "jobs:f", "-c", "shop.odcs.yaml"]) == 0
    printed = capsys.readouterr().out
    assert "required" not in printed.partition("name: customer_id")[2].partition("- name:")[2]
    assert "primaryKey: true" in printed.partition("name: customer_id")[2].partition("- name:")[0]


def test_the_columns_of_a_pivot_are_not_equal(job):
    source = """
def f(orders: DataFrame):
    wide = orders.groupBy("customer_id").pivot("order_id", [1, 2]).agg(F.max("amount"))
    return wide.dropDuplicates(["1"])
"""
    assert job(source, "f", key="1").findings == ()
    assert rules(job(source, "f", key="2")) == ["output-key"]


def test_infer_says_what_it_does_not_know(files, capsys):
    files(
        PLAIN.replace('F.sum("amount")', 'F.expr("sum(amount * 1.5)")').replace(
            "customer_id", "order_date"
        )
    )
    assert main(["infer", "jobs:per_customer", "orders=orders", "-c", "shop.odcs.yaml"]) == 0
    printed = capsys.readouterr().out
    assert "The type of spent is not known" in printed
    assert "One row per order_date, but NULL may be among them" in printed
    assert "- name: per_customer" in printed


def test_infer_of_a_function_that_stops(files, capsys):
    files(PLAIN.replace('"amount"', '"amuont"'))
    assert main(["infer", "jobs:per_customer", "-c", "shop.odcs.yaml"]) == 1
    said = capsys.readouterr()
    assert said.out == ""
    assert "unknown-column" in said.err


def test_infer_with_a_binding_that_is_none(files, capsys):
    files(PLAIN)
    assert main(["infer", "jobs:per_customer", "orders", "-c", "shop.odcs.yaml"]) == 2
    assert "PARAMETER=TABLE" in capsys.readouterr().err


# Joins of text with something else


def test_a_join_of_text_with_a_number(job):
    source = "def f(orders: DataFrame, customers: DataFrame):\n    return orders.join(customers, CONDITION)\n"
    pair = "orders.order_id = customers.country"
    allowed = {"undeclared-join": "x", "join-type": {pair: "country holds numbers"}}
    wrong = source.replace("CONDITION", "orders.order_id == customers.country")
    assert "join-type" in rules(job(wrong))
    assert "join-type" not in [
        f.rule for f in job(wrong, allow=allowed).findings if f.severity != "allowed"
    ]
    cast = "orders.order_id.cast('string') == customers.country"
    assert "join-type" not in rules(job(source.replace("CONDITION", cast)))
    computed = "orders.order_id + 1 == customers.country"
    assert "join-type" not in rules(job(source.replace("CONDITION", computed)))
    number = "orders.order_id == customers.customer_id"
    assert "join-type" not in rules(job(source.replace("CONDITION", number)))
