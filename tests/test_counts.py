"""Rows counted twice, rows lost and rows that are not one per key: what a join does to a sum."""

import pytest
from shop import line_of, rules

FRAMES = "orders: DataFrame, customers: DataFrame, items, parcels: DataFrame"
SETUP = """both = orders.join(items, "order_id")
    w = Window.partitionBy("customer_id")
    per_order = items.groupBy("order_id").agg(F.sum("qty").alias("units"))
"""


def run(job, body, setup=SETUP, **options):
    source = f"def f(spark: SparkSession, {FRAMES}):\n    {setup}    {body}\n"
    return job(source, items="order_items", **options)


# Sums (design 7.3)

COUNTED_ONCE = {
    "the many side": "return both.groupBy('customer_id').agg(F.sum('qty'))",
    "both sides multiplied": "return both.agg(F.sum(F.col('qty') * F.col('amount')))",
    "both sides, one a condition": "return both.agg(F.sum(F.when(F.col('amount') > 1, F.col('qty'))))",
    "added up before the join": "return orders.join(per_order, 'order_id').agg(F.sum('amount'), F.sum('units'))",
    "the largest": "return both.agg(F.max('amount'), F.min('amount'), F.first('amount'), F.any_value('amount'))",
    "different values": "return both.agg(F.countDistinct('customer_id'), F.collect_set('amount'), F.sum_distinct('amount'))",
    "either": "return both.agg(F.bool_or(F.col('amount') > 1), F.expr('some(amount > 1)'), F.max_by('amount', 'line_no'))",
    "rows": "return both.groupBy('customer_id').count()",
    "a constant": "return both.agg(F.sum(F.lit(1)))",
    "one row of each": "return both.dropDuplicates(['order_id']).agg(F.sum('amount'))",
    "one row of each, by number": "n = Window.partitionBy('order_id').orderBy('line_no')\n"
    "    return both.withColumn('n', F.row_number().over(n)).filter('n = 1').agg(F.sum('amount'))",
    "only the first of each": "n = Window.partitionBy('order_id').orderBy('line_no')\n"
    "    return both.withColumn('n', F.row_number().over(n))"
    ".agg(F.sum(F.when(F.col('n') == 1, F.col('amount'))))",
    "distinct rows": "return both.select('order_id', 'amount').distinct().agg(F.sum('amount'))",
    "once in each group": "return both.groupBy('line_no').agg(F.sum('amount'))",
    "once in each part": "return both.withColumn('s', F.sum('amount').over(Window.partitionBy('line_no')))",
    "one line of each": "return orders.join(items.filter('line_no = 1'), 'order_id').agg(F.sum('amount'))",
    "a single order": "return both.filter('order_id = 7').agg(F.sum('qty'))",
    "the second group is new": "return both.groupBy('order_id').agg(F.max('amount').alias('a')).agg(F.sum('a'))",
    "a semi join": "return orders.join(items, 'order_id', 'left_semi').agg(F.sum('amount'))",
    "what a list holds": "return orders.select('order_id', F.explode('tags').alias('t')).agg(F.count('t'), F.collect_list('t'))",
    "what a list holds, in sql": "return spark.sql('SELECT COUNT(t) FROM orders LATERAL VIEW explode(tags) v AS t')",
    "every row with every row": "return orders.crossJoin(orders.agg(F.max('amount').alias('m'))).agg(F.sum('amount'))",
    "a share of the total": "t = orders.withColumn('s', F.col('amount') / F.sum('amount').over(w))\n"
    "    return t.groupBy('customer_id').agg(F.sum('s'))",
    "a total, once each": "t = orders.withColumn('s', F.sum('amount').over(w))\n"
    "    return t.dropDuplicates(['customer_id']).agg(F.sum('s'))",
    "a running total": "return orders.withColumn('s', F.sum('amount').over(w.orderBy('order_date')))",
    "united": "a = orders.select('amount')\n    return a.unionByName(a).agg(F.sum('amount'))",
    "pivoted by the lines": "return both.groupBy('customer_id').pivot('line_no', [1, 2]).agg(F.sum('amount'))",
    "a left join": "return orders.join(items, 'order_id', 'left').agg(F.sum('qty'))",
    "in sql": "return spark.sql('SELECT SUM(i.qty) AS q FROM orders o JOIN order_items i ON o.order_id = i.order_id "
    "HAVING SUM(i.qty) > 1 ORDER BY SUM(i.qty)')",
    "a sum in a subquery": "return spark.sql('SELECT o.customer_id, SUM(i.qty) AS q, (SELECT SUM(o.amount) FROM orders o) "
    "AS a FROM orders o JOIN order_items i ON o.order_id = i.order_id GROUP BY o.customer_id')",
    "a function of the group": "u = F.udf(lambda x: x)\n    return both.groupBy('customer_id').agg(u('customer_id'))",
    "a function of the largest": "u = F.udf(lambda x: x)\n    return both.groupBy('customer_id').agg(u(F.max('amount')))",
    "by a function": "u = F.udf(lambda x: x)\n    return both.groupBy(u('amount').alias('k')).agg(F.sum('qty').alias('q')).agg(F.sum('q'))",
    "a function it groups by, in sql": "spark.udf.register('u', lambda x: x)\n"
    "    return spark.sql('SELECT u(o.amount) AS k, SUM(i.qty) AS q FROM orders o "
    "JOIN order_items i ON o.order_id = i.order_id GROUP BY u(o.amount)')",
    "a window in a subquery": "return spark.sql('SELECT o.order_id, x.s FROM orders o "
    "JOIN order_items i ON o.order_id = i.order_id JOIN (SELECT o.order_id, SUM(o.amount) "
    "OVER (PARTITION BY o.customer_id) AS s FROM orders o) x ON x.order_id = o.order_id')",
    "joined by several conditions as text": "return items.alias('i').join(orders.alias('o'), "
    "F.expr('o.order_id = i.order_id AND o.amount > 1')).agg(F.sum('qty'))",
    "renamed in a WITH": "return spark.sql('WITH x(a, b) AS (SELECT order_id, weight FROM parcels) SELECT SUM(b) AS s FROM x')",
    "the largest of some, in a window": "return spark.sql('SELECT o.order_id, MAX(o.amount) FILTER (WHERE o.amount > 1) "
    "OVER (PARTITION BY o.customer_id) AS m FROM orders o JOIN order_items i ON o.order_id = i.order_id')",
    "the same column again": "s = F.sum('qty')\n    return items.agg(s).crossJoin(both.agg(s.alias('t')))",
}  # fmt: skip


@pytest.mark.parametrize("case", COUNTED_ONCE)
def test_a_sum_that_counts_each_row_once(job, case):
    report = run(job, COUNTED_ONCE[case])
    assert report.findings == (), str(report)


COUNTED_TWICE = {
    "sum": "return both.groupBy('customer_id').agg(F.sum('amount'))",
    "sum, in short": "return both.groupBy('customer_id').sum('amount')",
    "sum, by a mapping": "return both.agg({'amount': 'sum'})",
    "average": "return both.agg(F.avg('amount'))",
    "count of a column": "return both.agg(F.count('customer_id'))",
    "list": "return both.agg(F.collect_list('amount'))",
    "xor": "return both.agg(F.bit_xor('customer_id'))",
    "median": "return both.agg(F.median('amount'))",
    "one that SQLGlot does not know": "return both.groupBy('customer_id').agg(F.expr('listagg(address.city)'))",
    "the same, by a function": "spark.udf.register('u', lambda x: x)\n"
    "    return spark.sql('SELECT u(o.customer_id) AS k, try_sum(o.amount) AS l FROM orders o "
    "JOIN order_items i ON o.order_id = i.order_id GROUP BY u(o.customer_id)')",
    "beside a list, of rows written out": "return spark.sql('SELECT SUM(v.z) AS s FROM VALUES (1, 2) AS v(k, z) "
    "LATERAL VIEW explode(array(1, 2)) e AS x')",
    "over a window": "return both.withColumn('s', F.sum('amount').over(w))",
    "over all": "return both.select(F.sum('amount').over(Window.partitionBy()).alias('s'))",
    "computed before": "return both.withColumn('v', F.col('amount') * 2).filter('v > 1').agg(F.sum('v'))",
    "computed in the sum": "return both.agg(F.round(F.sum(F.col('amount') * 2) / 3, 2))",
    "by the order": "return both.groupBy('order_id').agg(F.sum('amount'))",
    "a left join": "return orders.join(items, 'order_id', 'left').agg(F.sum('amount'))",
    "a right join": "return items.join(orders, 'order_id', 'right').agg(F.sum('amount'))",
    "a group joined to more": "return per_order.join(both, 'order_id').agg(F.sum('units'))",
    "both many sides": "a = items.join(parcels, ['order_id', 'line_no'], 'left')\n    return a.agg(F.sum('qty'))",
    "a parent of a parent": "return both.join(customers, 'customer_id').agg(F.count('country'))",
    "exploded": "return orders.select('amount', F.explode('tags')).agg(F.sum('amount'))",
    "exploded, in sql": "return spark.sql('SELECT SUM(amount) AS s FROM orders LATERAL VIEW explode(tags) v AS t')",
    "exploded after a join": "return both.select(F.explode('tags').alias('t')).agg(F.collect_list('t'))",
    "a total of each customer": "return orders.withColumn('s', F.sum('amount').over(w)).agg(F.sum('s'))",
    "a total of all": "return orders.withColumn('s', F.sum('amount').over(Window.partitionBy())).agg(F.sum('s'))",
    "a rollup": "return both.rollup('line_no').agg(F.sum('amount'))",
    "united": "a = both.select('amount')\n    return a.union(orders.select('amount')).agg(F.sum('amount'))",
    "united, the other way": "a = both.select('amount')\n    return orders.select('amount').union(a).agg(F.sum('amount'))",
    "through a view": "both.createOrReplaceTempView('v')\n    return spark.sql('SELECT SUM(amount) AS s FROM v')",
    "written and read": "both.write.saveAsTable('out')\n    return spark.table('out').agg(F.sum('amount'))",
    "in a having": "return spark.sql('SELECT o.customer_id FROM orders o JOIN order_items i ON o.order_id = i.order_id "
    "GROUP BY 1 HAVING SUM(o.amount) > 1')",
    "in a subquery": "return spark.sql('SELECT x.s FROM (SELECT SUM(o.amount) AS s FROM orders o JOIN order_items i "
    "ON o.order_id = i.order_id) x')",
    "pivoted by something else": "return both.groupBy('customer_id').pivot('qty', [1, 2]).agg(F.sum('amount'))",
    "in a pivot of sql": "return spark.sql('SELECT * FROM (SELECT o.amount, i.qty FROM orders o JOIN order_items i "
    "ON o.order_id = i.order_id) PIVOT (SUM(amount) FOR qty IN (1, 2))')",
    "one row for each value of both sides": "v = both.withColumn('v', F.col('amount') + F.col('qty'))\n"
    "    return v.dropDuplicates(['v']).agg(F.sum('amount'))",
    "one row for each value drawn by chance": "v = both.withColumn('v', F.col('amount') * F.rand())\n"
    "    return v.dropDuplicates(['v']).agg(F.sum('amount'))",
    "a percentile": "return spark.sql('SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY o.amount) AS p FROM orders o "
    "JOIN order_items i ON o.order_id = i.order_id')",
}  # fmt: skip


@pytest.mark.parametrize("case", COUNTED_TWICE)
def test_a_sum_that_counts_a_row_twice(job, case):
    report = run(job, COUNTED_TWICE[case])
    assert rules(report) == ["fan-out"], str(report)


def test_the_finding_names_the_sum_and_the_join(job, tmp_path):
    report = run(
        job,
        "both = both.filter('qty > 1')  # not here\n"
        "    totals = both.groupBy('customer_id').agg(F.sum('amount').alias('s'))  # sum\n"
        "    totals = totals.orderBy('s')\n"
        "    return totals.limit(3)",
    )
    [finding] = report.findings
    assert finding.line == line_of(tmp_path, "# sum")
    join = line_of(tmp_path, "both = orders.join")
    assert finding.message.startswith(
        f"sum(amount) reads orders.amount, but the join at jobs.py:{join} repeats each orders row "
        "once per order_items row"
    )


def test_the_join_named_is_the_one_that_repeats(job, tmp_path):
    report = run(
        job,
        "a = orders.join(customers, 'customer_id')\n"
        "    b = a.join(items, 'order_id')  # repeats\n"
        "    c = b.join(customers.select('customer_id', F.lit(1).alias('x')), 'customer_id')\n"
        "    return c.agg(F.sum('amount'))",
    )
    [finding] = report.findings
    assert f"the join at jobs.py:{line_of(tmp_path, '# repeats')} repeats" in finding.message


def test_one_sum_is_allowed_by_its_name(job):
    body = "return both.agg(F.sum('amount'), F.avg('amount'))"
    report = run(job, body, allow={"fan-out": {"SUM(amount)": "weighted by lines"}})
    assert [(f.rule, f.severity) for f in report.findings] == [
        ("fan-out", "allowed"),
        ("fan-out", "error"),
    ]
    assert run(job, body, allow={"fan-out": "weighted by lines"}).ok


# Many-to-many

MANY = {
    "two children of one parent": ("return both.join(parcels, 'order_id')", ["many-to-many"]),
    "two children, both declared": (
        "return both.withColumnRenamed('line_no', 'l').join(items.alias('j'), 'order_id')",
        ["many-to-many"],
    ),
    "one of them grouped": (
        "return both.join(per_order.withColumnRenamed('units', 'u'), 'order_id')",
        [],
    ),
    "only looked for": ("return both.join(parcels, 'order_id', 'left_semi')", ["undeclared-join"]),
    "compared with a computed day": (
        "d = orders.groupBy('order_date').count()\n"
        "    return items.withColumn('d', F.current_date()).join(d, F.col('d') == d.order_date)",
        ["undeclared-join"],
    ),
}


@pytest.mark.parametrize("case", MANY)
def test_many_to_many(job, case):
    body, expected = MANY[case]
    report = run(job, body)
    assert rules(report) == expected, str(report)


def test_a_many_to_many_join_is_allowed_by_its_columns(job):
    body = "return both.join(items.alias('j'), both.order_id == F.col('j.order_id'))"
    name = "orders.order_id = order_items.order_id"
    report = run(job, body, allow={"many-to-many": {name: "every pair is wanted"}})
    assert report.ok, str(report)
    assert not run(job, body, allow={"undeclared-join": {name: "every pair is wanted"}}).ok


# Rows lost

LOST = {
    "a foreign key that may be NULL": "return parcels.join(items, ['order_id', 'line_no'])",
    "the other way round": "return items.join(parcels, ['order_id', 'line_no'])",
    "in sql": "return spark.sql('SELECT p.weight FROM parcels p JOIN order_items i "
    "ON p.order_id = i.order_id AND p.line_no = i.line_no')",
    "a left join, then a filter": "return customers.join(orders, 'customer_id', 'left').filter('amount > 1')",
    "a filter some steps later": "a = customers.join(orders, 'customer_id', 'left').select('country', F.col('amount').alias('a'))\n"
    "    return a.withColumn('x', F.lit(1)).where(F.col('a') == 1)",
    "a filter on a computed column": "o = orders.withColumn('v', F.col('amount') * 2)\n"
    "    return customers.join(o, 'customer_id', 'left').filter('v > 1')",
    "a left join, then an inner one": "a = customers.join(orders, 'customer_id', 'left').select('country', 'order_id')\n"
    "    return a.join(items, 'order_id')",
    "a left join on the other side of an inner one": "a = customers.join(orders, 'customer_id', 'left')\n"
    "    return items.join(a, 'order_id')",
    "a left join, then a filter in an inner one": "a = customers.join(orders, 'customer_id', 'left')\n"
    "    c = customers.select(F.col('customer_id').alias('k'))\n"
    "    return c.join(a, (F.col('k') == a.customer_id) & (a.amount > 1))",
    "a right join, then a filter": "return orders.join(customers, 'customer_id', 'right').filter('amount > 1')",
    "a filter in sql": "return spark.sql('SELECT c.country FROM customers c LEFT JOIN orders o "
    "ON c.customer_id = o.customer_id WHERE o.amount > 1')",
}  # fmt: skip


@pytest.mark.parametrize("case", LOST)
def test_rows_that_a_join_loses(job, case):
    report = run(job, LOST[case])
    assert rules(report) == ["row-loss"], str(report)
    assert report.ok


KEPT = {
    "a left join": "return parcels.join(items, ['order_id', 'line_no'], 'left')",
    "without the NULLs": "return parcels.dropna().join(items, ['order_id', 'line_no'])",
    "only looked for": "return parcels.join(items, ['order_id', 'line_no'], 'left_semi')",
    "a filter before the join": "return customers.join(orders.filter('amount > 1'), 'customer_id', 'left')",
    "a filter in the join": "return customers.join(orders, (customers.customer_id == orders.customer_id)"
    " & (orders.amount > 1), 'left')",
    "a filter on the kept side": "return customers.join(orders, 'customer_id', 'left').filter(\"country = 'x'\")",
    "a filter that keeps NULL": "return customers.join(orders, 'customer_id', 'left')"
    ".filter('amount > 1 or amount is null')",
    "the rows without": "return customers.join(orders, 'customer_id', 'left').filter('amount is null')",
    "filled": "return customers.join(orders, 'customer_id', 'left').fillna(0, ['amount']).filter('amount < 1')",
    "joined to more": "a = customers.join(orders, 'customer_id', 'left')\n"
    "    return a.join(items.select('order_id'), 'order_id', 'left')",
    "grouped": "return customers.join(orders, 'customer_id', 'left').groupBy('country')"
    ".agg(F.sum('amount').alias('s')).filter('s > 1')",
}  # fmt: skip


@pytest.mark.parametrize("case", KEPT)
def test_rows_that_are_kept(job, case):
    report = run(job, KEPT[case])
    assert report.findings == (), str(report)


def test_lost_rows_are_reported_once_and_allowed_by_the_join(job, tmp_path):
    body = (
        "a = customers.join(orders, 'customer_id', 'left')  # join\n"
        "    b = a.filter('amount > 1')  # filter\n"
        "    return b.select('country', 'amount').orderBy('amount')"
    )
    [finding] = run(job, body).findings
    assert finding.line == line_of(tmp_path, "# filter")
    assert f"jobs.py:{line_of(tmp_path, '# join')}" in finding.message
    name = "customers.customer_id = orders.customer_id"
    report = run(job, body, allow={"row-loss": {name: "only customers who ordered"}})
    assert [f.severity for f in report.findings] == ["allowed"]


# The key of the result

KEYED = {
    "grouped": ("return both.groupBy('customer_id').count()", "customer_id"),
    "a key of a table": ("return orders.select('order_id', 'amount')", "order_id"),
    "more than a key": ("return orders", ["order_id", "amount"]),
    "two columns": ("return both", ["Order_ID", "line_no"]),
    "renamed": ("return orders.select(F.col('order_id').alias('Id'))", "id"),
}


@pytest.mark.parametrize("case", KEYED)
def test_a_result_with_the_key_it_should_have(job, case):
    body, key = KEYED[case]
    report = run(job, body, key=key)
    assert report.findings == (), str(report)
    assert "one row per" in report.proven[-1]


NOT_KEYED = {
    "repeated": ("return both", "order_id"),
    "may be NULL": ("return customers.join(orders, 'customer_id', 'left')", "order_id"),
    "unpivoted": (
        "return spark.sql('SELECT order_id, v FROM (SELECT * FROM orders) UNPIVOT (v FOR k IN (customer_id, amount))')",
        "order_id",
    ),
    "computed": ("return orders.withColumn('order_id', F.abs('order_id'))", "order_id"),
}


@pytest.mark.parametrize("case", NOT_KEYED)
def test_a_result_without_the_key_it_should_have(job, case):
    body, key = NOT_KEYED[case]
    assert rules(run(job, body, key=key)) == ["output-key"]


@pytest.mark.parametrize(
    "body, rule",
    [
        ("return orders.select('amount')", "unknown-column"),
        ("return orders, items", "not-checked"),
        ("orders.write.saveAsTable('x')", "not-checked"),
    ],
)
def test_a_key_that_cannot_be_looked_for(job, body, rule):
    assert rules(run(job, body, key="order_id")) == [rule]


def test_a_key_given_in_the_annotation(job):
    source = """
        def f(orders: DataFrame) -> Annotated[DataFrame, "key: customer_id, order_date"]:
            return orders.STEP
        """
    assert job(source.replace("STEP", "dropDuplicates(['order_date', 'customer_id'])")).ok
    assert rules(job(source.replace("STEP", "select('*')"))) == ["output-key"]


def test_a_key_in_an_annotation_that_cannot_be_evaluated(job):
    """As when a name is imported for type checkers only."""
    source = """
        def f(orders: DataFrame) -> 'Annotated[OnlyForTypeCheckers, "key:order_date, customer_id"]':
            return orders
        """
    assert rules(job(source)) == ["output-key"]


@pytest.mark.parametrize("key", ["", [], [1], 3])
def test_a_key_that_is_none(job, key):
    with pytest.raises((TypeError, ValueError), match="key"):
        run(job, "return orders", key=key)


# Merges

SEVERAL = {
    "updated": (".whenMatchedUpdate(set={'t.amount': 's.qty'})", ["repeated-source"]),
    "deleted under a condition": (".whenMatchedDelete('s.qty > 1')", ["repeated-source"]),
    "deleted": (".whenMatchedDelete()", []),
    "only added": (".whenNotMatchedInsert(values={'order_id': 's.order_id'})", []),
    "deleted, or updated": (
        ".whenMatchedDelete('s.qty > 1').whenMatchedUpdate(set={'amount': 's.qty'})",
        ["repeated-source"],
    ),
}


@pytest.mark.parametrize("case", SEVERAL)
def test_several_source_rows_for_one_target_row(job, case):
    clauses, expected = SEVERAL[case]
    head = """from delta.tables import DeltaTable
    target = DeltaTable.forName(spark, "orders").alias("t")
"""
    merge = "target.merge(items.alias('s'), 't.order_id = s.order_id')" + clauses + ".execute()"
    report = run(job, merge, head)
    assert rules(report) == expected, str(report)
    grouped = merge.replace("items.", "items.groupBy('order_id').agg(F.sum('qty').alias('qty')).")
    assert run(job, grouped, head).findings == ()


def test_a_merge_on_a_key_that_may_be_null_loses_nothing(job):
    """What matches nothing is left as it is, or added."""
    body = """from delta.tables import DeltaTable
    target = DeltaTable.forName(spark, "parcels").alias("t")
    target.merge(items.alias("s"), "t.order_id = s.order_id AND t.line_no = s.line_no")\\
        .whenMatchedUpdate(set={"weight": "s.qty"}).execute()"""
    report = run(job, body)
    assert report.findings == (), str(report)
