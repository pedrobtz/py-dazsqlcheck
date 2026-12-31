"""`check()` end to end: each test writes a job, and the job is traced in its own process."""

import time

import pytest
from shop import CONTRACT, LAKE, line_of, rules

import dazsqlcheck as dsc

# Shapes of function (design 5.3)

SHAPES = {
    "frames in, frame out": """
        def f(orders: DataFrame, customers: DataFrame):
            return orders.join(customers, "customer_id").select("COLUMN")
        """,
    "session in, reads inside": f"""
        def f(spark: SparkSession):
            orders = spark.read.format("delta").load("{LAKE}/orders/")
            return orders.join(spark.table("customers"), "customer_id").select("COLUMN")
        """,
    "writes and returns nothing": f"""
        def f():
            spark = SparkSession.builder.appName("job").config("a", "b").getOrCreate()
            orders = spark.table("main.sales.orders")
            both = orders.join(spark.table("customers"), "customer_id").select("COLUMN")
            both.write.format("delta").mode("overwrite").partitionBy("COLUMN").save("{LAKE}/out")
        """,
    "sql text inside": """
        def f(spark: SparkSession):
            return spark.sql(
                "SELECT o.COLUMN FROM orders o JOIN main.sales.customers c "
                "ON o.customer_id = c.customer_id"
            )
        """,
    "sql over a temp view": """
        def f(orders: DataFrame, spark: SparkSession):
            orders.filter("amount > 0").createOrReplaceTempView("big")
            return spark.sql(
                "SELECT big.COLUMN FROM big JOIN customers USING (customer_id)"
            )
        """,
    "an action in the middle": """
        def f(orders: DataFrame, customers: DataFrame):
            if orders.count() == 0:
                return orders
            return orders.join(customers, "customer_id").select("COLUMN")
        """,
}


@pytest.mark.parametrize("shape", SHAPES)
def test_each_shape_passes_and_its_misspelling_fails(job, shape):
    good = job(SHAPES[shape].replace("COLUMN", "amount"))
    assert good.ok, str(good)
    assert any("orders.customer_id -> customers.customer_id" in line for line in good.proven)
    bad = job(SHAPES[shape].replace("COLUMN", "amuont"))
    assert not bad.ok
    [finding] = [f for f in bad.findings if f.severity == "error"]
    assert finding.rule == "unknown-column"
    assert "amuont" in finding.message
    assert "Did you mean amount?" in finding.message


def test_an_action_is_reported_and_is_not_an_error(job, recwarn):
    report = job(SHAPES["an action in the middle"].replace("COLUMN", "amount"))
    assert rules(report) == ["action"]
    report.assert_ok()
    assert "count()" in str(recwarn.pop(dsc.PartlyCheckedWarning).message)


def test_the_finding_names_the_line(job, tmp_path):
    report = job(
        """
        def helper(df):
            return df.withColumn("double", F.col("amonut") * 2)  # here

        def f(orders: DataFrame):
            return helper(orders).select("double")
        """
    )
    [finding] = report.findings
    assert (finding.file, finding.line) == ("jobs.py", line_of(tmp_path, "# here"))
    with pytest.raises(AssertionError, match=r"jobs\.py:\d+.*\n?.*amonut"):
        report.assert_ok()


# Columns

FINE = {
    "case": 'orders.select("ORDER_ID", F.col("Amount"))',
    "struct": 'orders.select("address.city", F.col("address").getField("zip"))',
    "lambda": 'orders.select(F.transform("tags", lambda t: F.upper(t)).alias("t"))',
    "explode": 'orders.select("order_id", F.explode("tags").alias("tag")).filter("tag = 1")',
    "spaces": 'orders.select("`Ship Mode`")',
    "spaces unquoted": 'orders.select(orders["Ship Mode"])',
    "original case": "orders.select([c for c in orders.columns if c == 'Ship Mode'])",
    "attribute": "orders.filter(orders.amount > 1)",
    "alias like a column": 'orders.alias("amount").select("amount", "amount.order_id")',
    "alias after filter": 'orders.alias("o").filter("amount > 1").select("o.order_id")',
    "filter on a column just dropped": 'orders.select("order_id").filter(F.col("amount") > 1)',
    "sort by a column just dropped": 'orders.select("order_id").orderBy(F.desc("amount"))',
    "rename of a missing column": 'orders.withColumnRenamed("nope", "x")',
    "drop of a missing column": 'orders.drop("nope")',
    "selectExpr": 'orders.selectExpr("*", "amount * 2 AS twice").select("twice", "order_id")',
    "window": 'orders.withColumn("n", F.row_number().over(Window.partitionBy("customer_id")'
    '.orderBy(F.desc("amount")))).filter("n = 1").drop("n")',
    "dropDuplicates": 'orders.dropDuplicates(["customer_id"]).select("amount")',
    "aggregate": 'orders.groupBy("customer_id").agg(F.sum("amount").alias("s")).select("s")',
    "aggregate by dict": 'orders.groupBy("customer_id").agg({"amount": "sum"})',
    "count": 'orders.groupBy("customer_id").count().filter("count > 1")',
    "rollup": 'orders.rollup("customer_id").agg(F.sum("amount").alias("s")).select("s")',
    "pivot": 'orders.groupBy("customer_id").pivot("order_id", [1, 2]).agg(F.sum("amount"))',
    "union": 'orders.unionByName(orders).select("amount")',
    "subtract": 'orders.subtract(orders).select("amount")',
    "udf": 'orders.withColumn("x", F.udf(lambda v: v, "string")("amount")).select("x")',
    "cache": 'orders.cache().persist().unpersist().repartition(4, "amount").select("amount")',
    "schema": "orders.select([f.name for f in orders.schema.fields])",
    "dtypes": "orders.select([n for n, t in orders.dtypes if t == 'decimal(18,2)'])"
    '.select("amount")',
    "na": 'orders.na.fill({"amount": 0}).dropna(subset=["amount"]).select("amount")',
    "sample": 'orders.sample(0.1).limit(3).distinct().select("amount")',
    "spaces after a join": 'orders.join(orders.sparkSession.table("customers"), "customer_id")'
    '.select("Ship Mode")',
    "spaces and a star": 'orders.alias("o").select("o.*").select("Ship Mode")',
    "Spark's name for an aggregate": 'orders.groupBy("customer_id").agg(F.sum("amount"), '
    'F.count("*"), F.countDistinct("order_id"), F.max(F.col("amount") + 1)).select('
    '"sum(amount)", "count(1)", "count(DISTINCT order_id)", "max((amount + 1))")',
    "Spark's name, renamed": 'orders.groupBy("customer_id").agg({"amount": "sum", "*": "count"})'
    '.withColumnRenamed("sum(amount)", "s").withColumnRenamed("count(1)", "n").select("s", "n")',
    "Spark's name for an expression": 'orders.select(F.upper("Ship Mode"), F.col("amount") + 1,'
    ' F.col("order_id").cast("string")).select("upper(Ship Mode)", "(amount + 1)", "order_id")',
    "Spark's name for exploded": 'orders.select(F.explode("tags")).select("col"), '
    'orders.select(F.posexplode("tags")).select("pos", "col")',
    "Spark's name for a group": 'orders.groupBy(F.year("order_date")).count()'
    '.select("year(order_date)", "count")',
    "by position and by list": 'orders[orders.amount > 1][["amount", "order_id"]]',
    "toDF": 'orders.toDF(*[c.lower().replace(" ", "_") for c in orders.columns])'
    '.select("ship_mode")',
    "eighty steps": "functools.reduce(lambda d, i: d.withColumn(f'n{i}', F.col('amount') + i), "
    "range(80), orders).select('n79')",
    "struct by item": 'orders.select(F.col("address")["zip"].alias("z")).select("z")',
    "transform": 'orders.transform(lambda d: d.select("amount"))',
    "hasattr": 'orders.select("amount") if not hasattr(orders, "nope") else None',
}


@pytest.mark.parametrize("case", FINE)
def test_correct_code_has_no_finding(job, case):
    report = job(f"def f(orders: DataFrame):\n    return {FINE[case]}\n")
    assert report.findings == (), str(report)


WRONG = {
    "select": 'orders.select("amuont")',
    "getitem": 'orders.select(orders["amuont"])',
    "attribute": "orders.select(orders.amuont)",
    "filter text": 'orders.filter("amuont > 1")',
    "groupBy": 'orders.groupBy("amuont").count()',
    "groupBy, never aggregated": 'orders.groupBy("amuont") and orders',
    "agg": 'orders.agg(F.sum("amuont"))',
    "agg by dict": 'orders.groupBy("order_id").agg({"amuont": "sum"})',
    "orderBy": 'orders.orderBy("amuont")',
    "window": 'orders.select(F.sum("amount").over(Window.partitionBy("amuont")))',
    "dropDuplicates": 'orders.dropDuplicates(["amuont"])',
    "inside a lambda": 'orders.select(F.transform("tags", lambda t: F.concat(t, F.col("amuont"))))',
    "selectExpr": 'orders.selectExpr("amuont * 2 AS x")',
    "by alias": 'orders.alias("o").select("o.amuont")',
    "dropped earlier": 'orders.drop("amount").withColumn("amuont2", F.col("amount"))',
    "after an aggregate": 'orders.groupBy("order_id").count().filter("amount > 1")',
    "struct field": 'orders.select("address.amuont")',
    "struct field by name": 'orders.filter(F.col("address").getField("amuont") == "a")',
    "of another frame": 'orders.select(orders.sparkSession.table("customers").country)',
    "after a rename": 'orders.withColumnRenamed("amount", "x").select(orders.amount)',
    "union of frames with other columns": 'orders.unionByName(orders.drop("amount"))',
    "join by name": 'orders.join(orders, "amuont")',
    "partitionBy": 'orders.write.partitionBy("amuont").saveAsTable("t")',
}


@pytest.mark.parametrize("case", WRONG)
def test_unknown_column(job, case):
    report = job(f"def f(orders: DataFrame):\n    return {WRONG[case]}\n")
    assert rules(report) == ["unknown-column"], str(report)


def test_a_field_that_cannot_be_checked_is_reported(job):
    report = job(
        """
        def f(orders: DataFrame):
            s = F.expr("from_json(`Ship Mode`, schema_of_json('{}'))")
            return orders.withColumn("s", s).select("s.nope")
        """
    )
    assert rules(report) == ["unknown"], str(report)


def test_a_field_of_a_struct_made_in_the_job(job):
    source = """
        def f(orders: DataFrame):
            return orders.withColumn("s", F.struct("amount")).select("s.NAME")
        """
    assert job(source.replace("NAME", "amount")).findings == ()
    assert rules(job(source.replace("NAME", "nope"))) == ["unknown-column"]


def test_functions_and_types_imported_by_name(job):
    report = job(
        """
        from pyspark.sql.functions import broadcast, col, pandas_udf, udf
        from pyspark.sql.types import LongType, StringType, StructField, StructType
        import pyspark.sql.functions as again
        import pyspark.sql.types as types

        @udf(returnType=StringType())
        def loud(text):
            return text.upper()

        def f(orders: DataFrame, spark: SparkSession):
            assert isinstance(orders.schema["order_id"].dataType, types.LongType)
            made = spark.createDataFrame([(1, "a")], StructType([StructField("k", LongType()),
                                                                 StructField("v", StringType())]))
            return made.select(loud("v").alias("v")), broadcast(orders).select(again.col("amount"))
        """
    )
    assert report.findings == (), str(report)


def test_a_column_is_not_given_to_the_wrong_frame(job):
    """Two inputs from one frame, and a condition on a third."""
    report = job(
        """
        def f(orders: DataFrame, customers: DataFrame):
            a = orders.select(F.col("order_id").alias("i"))
            b = orders.select(F.col("order_id").alias("k"), "customer_id")
            pair = a.join(b, a.i == b.k)
            return pair.join(customers, pair.i == customers.customer_id)
        """
    )
    [finding] = report.findings  # a and b have one row per order
    assert "orders.order_id = customers.customer_id" in finding.message, str(report)


def test_one_column_object_used_twice_after_a_join(job):
    report = job(
        """
        def f(orders: DataFrame, customers: DataFrame):
            c = F.col("amount")
            both = orders.join(customers, "customer_id")
            a = both.groupBy("country").agg(F.sum(c).alias("a"), F.count(c).alias("b"))
            return a, both.select(c, (c + 1).alias("d"), c.alias("e")), orders.select(c)
        """
    )
    assert report.findings == (), report


def test_an_unknown_column_that_the_job_swallows_is_still_reported(job):
    report = job(
        """
        def f(orders: DataFrame):
            try:
                return orders.select("amuont")
            except Exception:
                return orders
        """
    )
    assert rules(report) == ["unknown-column"]


@pytest.mark.parametrize(
    "use",
    [
        'both.select("customer_id")',
        'both.filter(F.col("customer_id") > 1)',
        'both.select("*").select("customer_id")',
        'both.select(both["customer_id"])',
        'both.groupBy("customer_id").count()',
    ],
)
def test_ambiguous_column(job, use):
    report = job(
        f"""
        def f(orders: DataFrame, customers: DataFrame):
            both = orders.join(customers, orders.customer_id == customers.customer_id)
            return {use}
        """
    )
    assert rules(report) == ["ambiguous-column"], str(report)


def test_ambiguous_column_in_sql(job):
    report = job(
        """
        def f(spark: SparkSession):
            return spark.sql("SELECT customer_id FROM orders o JOIN customers c "
                             "ON o.customer_id = c.customer_id")
        """
    )
    assert rules(report) == ["ambiguous-column"], str(report)


def test_a_column_of_both_sides_is_fine_when_qualified_or_joined_by_name(job):
    report = job(
        """
        def f(orders: DataFrame, customers: DataFrame):
            on = orders.customer_id == customers.customer_id
            first = orders.join(customers, on).select(orders["customer_id"], "country")
            second = orders.join(customers, on).drop(customers["customer_id"])
            third = orders.join(customers, "customer_id").filter("customer_id > 1")
            return first, second.select("customer_id"), third.select("customer_id")
        """
    )
    assert report.findings == (), str(report)


# Tables

UNKNOWN_TABLES = {
    "table": 'spark.table("ordres")',
    "read.table": 'spark.read.table("dev.sales.orders")',
    "path": f'spark.read.format("delta").load("{LAKE}/ordres")',
    "parquet": 'spark.read.parquet("/tmp/orders")',
    "sql": 'spark.sql("SELECT * FROM ordres")',
    "sql subquery": 'spark.sql("SELECT * FROM orders WHERE order_id IN (SELECT x FROM ordres)")',
}


@pytest.mark.parametrize("case", UNKNOWN_TABLES)
def test_unknown_table(job, case):
    report = job(f"def f(spark: SparkSession):\n    return {UNKNOWN_TABLES[case]}\n")
    assert rules(report) == ["unknown-table"], str(report)


KNOWN_TABLES = {
    "alias": 'spark.table("gold.orders_v2")',
    "case and quotes": 'spark.table("`Main`.sales.ORDERS")',
    "qualified by its name": 'spark.table("orders").select("orders.amount")',
    "option path": f'spark.read.option("path", "{LAKE}/orders").load()',
    "sql path": f'spark.sql("SELECT amount FROM delta.`{LAKE}/orders`")',
    "sql alias": 'spark.sql("SELECT orders_v2.amount FROM gold.orders_v2")',
    "sql cte": 'spark.sql("WITH b AS (SELECT amount FROM orders) SELECT amount FROM b")',
    "sql create view": '(spark.sql("CREATE OR REPLACE TEMP VIEW v AS SELECT amount FROM orders")'
    ' and None) or spark.table("v").select("amount")',
    "sql pivot": 'spark.sql("SELECT * FROM (SELECT customer_id, amount, order_id FROM orders) '
    'PIVOT (sum(amount) FOR order_id IN (1 AS a, 2 AS b))")',
    "sql qualify": 'spark.sql("SELECT sum(amount) OVER (PARTITION BY customer_id) AS w FROM orders '
    'QUALIFY w > 1")',
    "DeltaTable": f'__import__("delta.tables").DeltaTable.forPath(spark, "{LAKE}/orders").toDF()'
    '.select("amount")',
    "sql parameter": 'spark.sql("SELECT amount FROM {o} WHERE amount > :x", args={"x": 1},'
    ' o=spark.table("orders"))',
}


@pytest.mark.parametrize("case", KNOWN_TABLES)
def test_known_table(job, case):
    report = job(f"def f(spark: SparkSession):\n    return {KNOWN_TABLES[case]}\n")
    assert report.findings == (), str(report)


def test_a_view_replaced_with_other_columns_is_the_new_view(job):
    report = job(
        """
        def f(orders: DataFrame, spark: SparkSession):
            orders.select("order_id").createOrReplaceTempView("v")
            spark.sql("SELECT order_id FROM v")
            orders.select("amount").createOrReplaceTempView("v")
            return spark.sql("SELECT amount FROM v")
        """
    )
    assert report.findings == (), str(report)


def test_a_table_the_job_wrote_can_be_read_back(job):
    report = job(
        """
        def f(orders: DataFrame, spark: SparkSession):
            orders.select("amount").write.saveAsTable("staging.amounts")
            return spark.table("staging.amounts").select("order_id")
        """
    )
    assert rules(report) == ["unknown-column"], str(report)


def test_every_kind_of_write_is_recorded(job):
    report = job(
        """
        def f(orders: DataFrame, spark: SparkSession):
            orders.write.mode("append").insertInto("a")
            orders.writeTo("b").using("delta").createOrReplace()
            orders.write.parquet("/lake/c")
            spark.sql("INSERT INTO d SELECT amount AS x FROM orders")
            spark.sql("CREATE TABLE e AS SELECT amount AS y FROM orders")
            spark.read.parquet("/lake/c").select("amount")
            for name, column in ("a", "amount"), ("b", "amount"), ("d", "x"), ("e", "y"):
                spark.table(name).select(column)
        """
    )
    assert report.findings == (), str(report)


# Joins

DECLARED = {
    "by name": 'orders.join(customers, "customer_id", "left")',
    "by list": 'customers.join(orders, ["customer_id"], "right")',
    "by condition": "orders.join(customers, customers.customer_id == orders.customer_id)",
    "null-safe": "orders.join(customers, orders.customer_id.eqNullSafe(customers.customer_id))",
    "with another condition": "orders.join(customers, (orders.customer_id == customers.customer_id)"
    " & (orders.amount > 5))",
    "through renames": 'orders.select(F.col("customer_id").alias("c")).filter("c > 1").join('
    'customers.withColumnRenamed("customer_id", "d"), F.col("c") == F.col("d"))',
    "through an aggregate": 'orders.groupBy("customer_id").agg(F.sum("amount")).join('
    'customers, "customer_id")',
    "through a union": 'orders.union(orders).join(customers, "customer_id")',
    "after another join": 'items.join(orders, "order_id").join(customers, "customer_id")',
    "composite": 'parcels.join(items, ["order_id", "line_no"], "left")',
    "three aliases": 'orders.alias("o").join(customers.alias("c"), F.col("o.customer_id") == '
    'F.col("c.customer_id")).join(items.alias("i"), F.col("o.order_id") == F.col("i.order_id"))'
    '.groupBy("c.country").agg(F.sum("i.qty"), F.max("o.amount"))',
    "semi": 'orders.join(customers, "customer_id", "left_semi")',
    "broadcast": 'orders.join(F.broadcast(customers), "customer_id")',
    "composite by aliases": 'parcels.alias("p").join(items.alias("i"), '
    '(F.col("p.order_id") == F.col("i.order_id")) & (F.col("p.line_no") == F.col("i.line_no")), "left")',
}
FRAMES = "orders: DataFrame, customers: DataFrame, items, parcels: DataFrame"


@pytest.mark.parametrize("case", DECLARED)
def test_declared_join(job, case):
    report = job(f"def f({FRAMES}):\n    return {DECLARED[case]}\n", items="order_items")
    assert report.findings == (), str(report)
    assert report.proven


UNDECLARED = {
    "no relationship": 'parcels.join(orders, "order_id")',
    "wrong column": "orders.join(customers, orders.order_id == customers.customer_id)",
    "half a composite key": 'parcels.join(items, "order_id")',
    "computed column": 'orders.withColumn("customer_id", F.col("customer_id") + 1).join('
    'customers, "customer_id")',
    "cast": 'orders.join(customers, orders.customer_id.cast("string") == customers.customer_id)',
    "or": "orders.join(customers, (orders.customer_id == customers.customer_id)"
    " | (orders.amount > 5))",
    "inequality": "orders.join(customers, orders.customer_id > customers.customer_id)",
    "cross": "orders.crossJoin(customers)",
    "no condition": "orders.join(customers)",
    "aggregated": 'orders.agg(F.max("customer_id").alias("customer_id")).join('
    'customers, "customer_id")',
    "union of different columns": 'orders.select("customer_id").union(orders.select("order_id"))'
    '.join(customers, "customer_id")',
    "never used": 'orders if parcels.join(orders, "order_id") else None',
}
# Of these, the ones in which a row of either side may meet several of the other
REPEATING = (
    "half a composite key",
    "cast",
    "or",
    "inequality",
    "cross",
    "no condition",
)


@pytest.mark.parametrize("case", UNDECLARED)
def test_undeclared_join(job, case):
    report = job(f"def f({FRAMES}):\n    return {UNDECLARED[case]}\n", items="order_items")
    expected = "many-to-many" if case in REPEATING else "undeclared-join"
    assert rules(report) == [expected], str(report)
    assert "no declared" in str(report) or "the join has no" in str(report)
    assert not report.ok


PAIRS = "a = orders.groupBy('customer_id').agg(F.sum('amount').alias('total'))\n    "

# A side with one row per value of the column repeats no row of the other.
ONE_PER_VALUE = {
    "by name": "b = orders.groupBy('customer_id').count()\n    return a.join(b, 'customer_id', 'left')",
    "after more steps": "b = orders.filter('amount > 1').groupBy('customer_id').count()"
    ".withColumn('x', F.lit(1)).filter('count > 1').withColumnRenamed('customer_id', 'c')\n"
    "    return a.join(b, (F.col('c') == a.customer_id) & (b.x < a.total))",
    "two columns": "c = items.groupBy('order_id', 'line_no').agg(F.sum('qty').alias('q'))\n"
    "    d = items.groupBy('line_no', 'order_id').count()\n"
    "    return c.join(d, ['order_id', 'line_no'])",
    "sql": "return spark.sql('SELECT x.n FROM (SELECT customer_id, COUNT(*) AS n FROM orders GROUP BY 1) x"
    " JOIN (SELECT customer_id AS k FROM orders GROUP BY customer_id HAVING COUNT(*) > 1) y"
    " ON x.customer_id = y.k')",
    "a group and its source": "return orders.join(a, 'customer_id')",
    "a group and its source, left": "return a.join(orders, 'customer_id', 'left')",
    "a group and more than its source": "return orders.join(customers, 'customer_id')"
    ".join(a, 'customer_id')",
    "a table and its own key": "return orders.alias('x').join(orders.alias('y'),"
    " F.col('x.order_id') == F.col('y.order_id'))",
    "the first of each": "w = Window.partitionBy('customer_id').orderBy('order_date')\n"
    "    b = orders.withColumn('n', F.row_number().over(w)).filter('n = 1').drop('n')\n"
    "    return orders.join(b, 'customer_id')",
    "the first of each, kept to the join": "w = Window.partitionBy('customer_id').orderBy('order_id')\n"
    "    b = orders.select('customer_id', F.row_number().over(w).alias('n')).alias('b')\n"
    "    return orders.alias('o').join(b, (F.col('o.customer_id') == F.col('b.customer_id'))"
    " & (F.col('b.n') == 1), 'left')",
    "without duplicates": "return orders.join(orders.select('customer_id').distinct(), 'customer_id')",
    "without duplicates of a column": "return orders.join("
    "orders.dropDuplicates(['customer_id']).select('customer_id', 'amount'), 'customer_id')",
    "part of a key, the rest fixed": "b = items.filter(F.col('line_no') == 1).select('order_id', 'qty')\n"
    "    return items.join(b, 'order_id')",
    "a key after a function of the job": "u = F.udf(lambda x: x)\n"
    "    return orders.join(a.withColumn('v', u('total')), 'customer_id')",
    "some of a group": "b = a.select('customer_id').subtract(customers.select('customer_id'))\n"
    "    return orders.join(b, 'customer_id')",
    "sql qualify": "return spark.sql('SELECT o.order_id FROM orders o JOIN (SELECT customer_id FROM orders"
    " QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY amount) = 1) f"
    " ON o.customer_id = f.customer_id')",
    "sql without JOIN": "return spark.sql('SELECT o.order_id FROM orders o, (SELECT customer_id, COUNT(*) AS n"
    " FROM orders GROUP BY customer_id) c WHERE o.customer_id = c.customer_id')",
}


@pytest.mark.parametrize("case", ONE_PER_VALUE)
def test_a_join_to_one_row_per_value(job, case):
    report = job(
        f"def f(spark: SparkSession, {FRAMES}):\n    {PAIRS}{ONE_PER_VALUE[case]}\n",
        items="order_items",
    )
    assert report.findings == (), str(report)
    assert "one row per" in report.proven[-1]


MORE_PER_VALUE = {
    "neither side is": "return orders.alias('x').join(orders.alias('y'), 'customer_id')",
    "grouped by more": "b = orders.groupBy('customer_id', 'order_date').count()\n"
    "    return orders.join(b, 'customer_id')",
    "half of the columns": "c = items.groupBy('order_id', 'line_no').count()\n"
    "    return c.join(c.withColumnRenamed('count', 'n'), 'order_id')",
    "another column": "b = orders.groupBy('order_id').count()\n"
    "    return a.join(b, a.customer_id == b.order_id)",
    "the same name in another table": "b = parcels.groupBy('order_id').count()\n"
    "    return b.join(orders.groupBy('order_id').agg(F.max('amount')), 'order_id')",
    "a column it is not grouped by": "b = orders.groupBy('order_id').agg(F.max('customer_id').alias('customer_id'))\n"
    "    return orders.join(b, 'customer_id')",
    "a group column left out": "b = orders.groupBy('customer_id', 'order_date').count().select('customer_id')\n"
    "    return orders.join(b, 'customer_id')",
    "exploded": "b = orders.groupBy('customer_id').agg(F.collect_list('amount').alias('l'))"
    ".select('customer_id', F.explode('l').alias('v'))\n    return orders.join(b, 'customer_id')",
    "exploded with stack": "b = orders.groupBy('customer_id').count()"
    ".selectExpr('customer_id', 'stack(2, 1, 2) as v')\n    return orders.join(b, 'customer_id')",
    "joined to more rows": "b = orders.groupBy('customer_id').count().alias('g').join(orders.alias('o'),"
    " F.col('g.count') == F.col('o.customer_id')).select('g.customer_id')\n"
    "    return orders.join(b, 'customer_id')",
    "ranked with ties": "w = Window.partitionBy('customer_id').orderBy('order_date')\n"
    "    b = orders.withColumn('n', F.rank().over(w)).filter('n = 1').drop('n')\n"
    "    return orders.join(b, 'customer_id')",
    "the first two of each": "w = Window.partitionBy('customer_id').orderBy('order_date')\n"
    "    b = orders.withColumn('n', F.row_number().over(w)).filter('n <= 2').drop('n')\n"
    "    return orders.join(b, 'customer_id')",
    "numbered and not filtered": "w = Window.partitionBy('customer_id').orderBy('order_date')\n"
    "    b = orders.withColumn('n', F.row_number().over(w))\n    return orders.join(b, 'customer_id')",
    "text that equals a number is not one text": 'return spark.sql("SELECT o.amount FROM orders o JOIN (SELECT DISTINCT `Ship Mode`, customer_id FROM orders WHERE `Ship Mode` = 1) b ON o.customer_id = b.customer_id")',
    "text that equals a number column": 'return spark.sql("SELECT o.amount FROM orders o JOIN (SELECT DISTINCT `Ship Mode`, customer_id FROM orders WHERE `Ship Mode` = customer_id) b ON o.customer_id = b.customer_id")',
    "a value of unknown type that equals a number": "return spark.sql(\"SELECT o.amount FROM orders o JOIN (SELECT DISTINCT m, customer_id FROM (SELECT CONCAT(`Ship Mode`, '') AS m, customer_id FROM orders) WHERE m = customer_id) b ON o.customer_id = b.customer_id\")",
    "beside a list": 'return spark.sql("SELECT o.amount FROM orders o JOIN (SELECT g.customer_id FROM (SELECT customer_id, collect_list(amount) AS l FROM orders GROUP BY customer_id) g JOIN LATERAL explode(g.l) AS t(v)) b ON o.customer_id = b.customer_id")',
    "text less numbers": 'return spark.sql("SELECT o.amount FROM orders o JOIN ((SELECT DISTINCT `Ship Mode` AS s FROM orders) EXCEPT ALL SELECT order_id FROM orders) b ON o.`Ship Mode` = b.s")',
    "all but one part of a key": "b = items.filter(~(F.col('line_no') == 1)).select('order_id', 'qty')\n"
    "    return items.join(b, 'order_id')",
    "drawn with replacement": "return orders.join(a.sample(True, 2.0), 'customer_id')",
    "united": "b = a.union(a)\n    return orders.join(b, 'customer_id')",
    "rollup": "b = orders.rollup('customer_id').count()\n    return orders.join(b, 'customer_id')",
    "cube": "b = orders.cube('customer_id').count()\n    return orders.join(b, 'customer_id')",
    "sql rollup": "return spark.sql('SELECT x.n FROM (SELECT customer_id, COUNT(*) AS n FROM orders"
    " GROUP BY ROLLUP (customer_id)) x JOIN orders y"
    " ON x.customer_id = y.customer_id')",
    "sql with rollup": "return spark.sql('SELECT x.n FROM (SELECT customer_id, COUNT(*) AS n FROM orders"
    " GROUP BY customer_id WITH ROLLUP) x JOIN orders y"
    " ON x.customer_id = y.customer_id')",
    "sql lateral view": "return spark.sql('SELECT x.n FROM (SELECT customer_id, v AS n FROM (SELECT"
    " customer_id, collect_list(amount) AS l FROM orders GROUP BY customer_id) LATERAL VIEW explode(l) t"
    " AS v) x JOIN orders y"
    " ON x.customer_id = y.customer_id')",
}


@pytest.mark.parametrize("case", MORE_PER_VALUE)
def test_other_joins_of_a_table_with_itself_are_undeclared(job, case):
    report = job(
        f"def f(spark: SparkSession, {FRAMES}):\n    {PAIRS}{MORE_PER_VALUE[case]}\n",
        items="order_items",
    )
    # Two groups that are one row per value each, of columns that are not declared to be related
    apart = ("the same name in another table", "another column")
    expected = "undeclared-join" if case in apart else "many-to-many"
    assert rules(report)[-1:] == [expected], str(report)
    assert set(rules(report)) <= {"undeclared-join", "many-to-many"}, str(report)


@pytest.mark.parametrize(
    "one, more",
    [
        ("orders.agg(F.max('amount').alias('m'))", "orders.groupBy('customer_id').agg(F.max('amount'))"),
        ("orders.select(F.sum('amount').alias('m'))", "orders.select(F.lit(1).alias('m'))"),
        ("orders.orderBy('amount').limit(1)", "orders.orderBy('amount').limit(2)"),
        ("orders.filter('order_id = 7')", "orders.filter('order_id > 7')"),
        ("spark.sql('SELECT MAX(amount) AS m FROM orders')", "spark.sql('SELECT amount AS m FROM orders')"),
    ],
)  # fmt: skip
def test_a_join_with_a_single_row_needs_no_condition(job, one, more):
    source = "def f(spark: SparkSession, orders: DataFrame, customers: DataFrame):\n    return "
    report = job(f"{source}customers.crossJoin({one})\n")
    assert report.findings == (), report
    assert "one row" in report.proven[0]
    assert rules(job(f"{source}customers.crossJoin({more})\n")) == ["many-to-many"]


def test_a_composite_key_split_over_two_instances_is_not_declared(job):
    report = job(
        """
        def f(parcels: DataFrame, items):
            a = items.select(F.col("order_id").alias("o"), F.col("line_no").alias("x"))
            b = items.select(F.col("order_id").alias("y"), F.col("line_no").alias("l"))
            pair = a.crossJoin(b)
            return pair.join(parcels, (F.col("o") == parcels.order_id)
                                      & (F.col("l") == parcels.line_no))
        """,
        items="order_items",
    )
    assert rules(report) == ["many-to-many"] * 2, str(report)
    assert "no declared relationship covers" in report.findings[1].message


def test_a_step_in_sql_named_like_the_table_it_reads(job):
    source = """
        def f(spark: SparkSession):
            return spark.sql("WITH orders AS (SELECT order_id, 1 AS n FROM orders) "
                             "SELECT orders.COLUMN FROM orders")
        """
    assert job(source.replace("COLUMN", "n")).findings == ()
    assert rules(job(source.replace("COLUMN", "amount"))) == ["unknown-column"]


def test_a_step_in_sql_and_an_alias_of_one_name(job):
    source = """
        def f(spark: SparkSession, customers: DataFrame):
            made = spark.sql("WITH c AS (SELECT * FROM orders), d AS (SELECT * FROM c) "
                             "SELECT c.order_id, d.customer_id FROM c "
                             "JOIN d ON c.customer_id = d.customer_id").alias("c")
            return made.join(customers.alias("d"), F.col("c.customer_id") == F.col("d.customer_id")
                             ).select("c.order_id", "d.COLUMN")
        """
    allow = {"many-to-many": {"orders.customer_id = orders.customer_id": "a test"}}
    assert job(source.replace("COLUMN", "country"), allow=allow).ok
    assert rules(job(source.replace("COLUMN", "order_id"), allow=allow))[1:] == ["unknown-column"]


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("SELECT 1 AS x FROM orders o, customers c WHERE o.customer_id = c.customer_id", []),
        ("SELECT 1 AS x FROM orders o, customers c WHERE o.amount = 1", ["many-to-many"]),
        ("SELECT 1 AS x FROM (SELECT customer_id AS k FROM orders) o JOIN customers c "
         "ON o.k = c.customer_id", []),
        ("SELECT 1 AS x FROM orders o JOIN (SELECT p.order_id AS k FROM parcels p JOIN orders q "
         "ON p.order_id = q.order_id) z ON z.k = o.order_id", ["undeclared-join"] * 2),
        ("SELECT o.order_id, t FROM orders o LATERAL VIEW explode(tags) v AS t", []),
    ],
)  # fmt: skip
def test_joins_in_sql(job, query, expected):
    report = job(f"def f(spark: SparkSession):\n    return spark.sql({query!r})\n")
    assert rules(report) == expected, str(report)


def test_every_undeclared_join_is_reported_once(job, tmp_path):
    report = job(
        """
        def f(orders: DataFrame, parcels: DataFrame):
            both = parcels.join(orders, "order_id")  # one
            both = both.filter("amount > 1").select("order_id").distinct()
            return both.join(orders, "order_id")  # two
        """
    )
    assert [f.line for f in report.findings] == [
        line_of(tmp_path, "# one"),
        line_of(tmp_path, "# two"),
    ]


def test_a_new_relationship_in_memory_is_used(job, tmp_path):
    source = f"def f({FRAMES}):\n    return {UNDECLARED['no relationship']}\n"
    assert not job(source, items="order_items").ok
    contract = dsc.Contract(CONTRACT)
    contract.relate("parcels.order_id", "orders.order_id")
    assert dsc.check("jobs:f", contract, items="order_items").ok


# Binding


# MERGE. What passes and what fails is what Delta 4.5 did with the same statements.

MERGE = """
    from delta.tables import DeltaTable
    def f(spark: SparkSession, orders: DataFrame, order_items: DataFrame, customers: DataFrame):
        spark.table("orders").filter("amount > 0").createOrReplaceTempView("updates")
        target = DeltaTable.forName(spark, "order_items").alias("t")
        source = orders.withColumn("line_no", F.lit(1)).withColumn("extra", F.lit(2)).alias("s")
        like = source.withColumn("qty", F.lit(3)).alias("s")
        narrow = orders.select("order_id", F.lit(1).alias("line_no")).alias("s")
        on = "t.order_id = s.order_id"
        BODY
    """

MERGES = {
    "explicit": """target.merge(source, on).whenMatchedUpdate(set={"qty": "s.extra"}).execute()""",
    "every clause": """(target.merge(source, on)
            .whenMatchedDelete("s.amount is null")
            .whenMatchedUpdate("t.qty <> s.extra", {"t.qty": F.col("s.extra") + F.col("t.qty")})
            .whenNotMatchedInsert(values={"order_id": "order_id", "t.line_no": "s.line_no"})
            .whenNotMatchedBySourceUpdate(condition="qty is null", set={"qty": "t.qty + 1"})
            .whenNotMatchedBySourceDelete().execute())""",
    "columns": """target.merge(source, F.col("t.order_id") == F.col("s.order_id")).whenMatchedDelete(
            F.col("s.extra") > 1).execute()""",
    "by the frames": """a = DeltaTable.forName(spark, "order_items")
        a.merge(orders, a.toDF()["order_id"] == orders["order_id"]).whenMatchedUpdate(
            set={"qty": orders["customer_id"]}).execute()""",
    "a name of one side": """target.merge(source, on).whenMatchedUpdate(
            set={"qty": "extra"}).execute()""",
    "a struct field": """DeltaTable.forName(spark, "orders").alias("t").merge(
            customers.alias("s"), "t.customer_id = s.customer_id").whenMatchedUpdate(
            set={"address.city": "s.country", "t.address.zip": F.lit("1")}).execute()""",
    "new columns, by evolution": """target.merge(source, on).withSchemaEvolution().whenMatchedUpdate(
            set={"extra": "s.extra"}).whenNotMatchedInsert(
            values={"order_id": "s.order_id", "extra": "s.extra"}).execute()""",
    "fewer columns, by evolution": """target.merge(narrow, on).whenMatchedUpdateAll(
            ).whenNotMatchedInsertAll().withSchemaEvolution().execute()""",
    "evolution by a setting": """spark.conf.set(
            "spark.databricks.delta.schema.autoMerge.enabled", "true")
        target.merge(narrow, on).whenMatchedUpdateAll().execute()""",
    "evolution by a setting of the session": """SparkSession.builder.config(
            "spark.databricks.delta.schema.autoMerge.enabled", True).getOrCreate()
        target.merge(narrow, on).whenMatchedUpdateAll().execute()""",
    "its result": """target.merge(source, on).whenMatchedDelete().execute().select(
            "num_affected_rows", "num_deleted_rows")""",
    "sql": """spark.sql('''MERGE INTO main.sales.order_items t USING orders s ON t.order_id = s.order_id
            WHEN MATCHED AND s.amount > 0 THEN UPDATE SET t.qty = s.customer_id
            WHEN MATCHED THEN DELETE
            WHEN NOT MATCHED THEN INSERT (order_id, qty) VALUES (s.order_id, 1)
            WHEN NOT MATCHED BY SOURCE AND t.qty = 1 THEN UPDATE SET qty = 0''')""",
    "sql without aliases": """spark.sql("MERGE INTO order_items USING updates ON "
            "order_items.order_id = updates.order_id WHEN MATCHED THEN DELETE")""",
    "sql, a query and stars": """spark.sql("MERGE INTO order_items t USING "
            "(SELECT order_id, 1 AS line_no, 2 AS qty FROM orders) s ON t.order_id = s.order_id "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED BY TARGET THEN INSERT *")""",
    "sql with a step before": """spark.sql("WITH c AS (SELECT order_id FROM orders) MERGE INTO "
            "order_items t USING c ON t.order_id = c.order_id WHEN MATCHED THEN DELETE")""",
    "a field of a new column, by evolution": """target.merge(source, on).withSchemaEvolution(
            ).whenMatchedUpdate(set={"address.city": "s.address.city"}).execute()""",
    "sql with a step named like the target, in full": """spark.sql("WITH order_items AS (SELECT "
            "order_id FROM orders) MERGE INTO sales.order_items t USING order_items s "
            "ON t.order_id = s.order_id WHEN MATCHED AND t.qty = 3 THEN DELETE")""",
    "sql, by evolution": """spark.sql("MERGE WITH SCHEMA EVOLUTION INTO order_items t USING orders s "
            "ON t.order_id = s.order_id WHEN MATCHED THEN UPDATE SET *")""",
}


def merge(job, body):
    return job(MERGE.replace("BODY", body))


@pytest.mark.parametrize("case", MERGES)
def test_correct_merge(job, case):
    report = merge(job, MERGES[case])
    assert report.findings == (), report
    assert len(report.proven) == 1, report


WRONG_MERGES = {
    "condition": ("target.merge(source, 't.order_id = s.order_idd').whenMatchedDelete()",
                  "unknown-column", "order_idd"),
    "ambiguous condition": ("target.merge(source, 'order_id = s.order_id').whenMatchedDelete()",
                            "ambiguous-column", "order_id"),
    "clause condition": ("target.merge(source, on).whenMatchedDelete('s.amnt > 0')",
                         "unknown-column", "amnt"),
    "value": ("target.merge(source, on).whenMatchedUpdate(set={'qty': 's.qtty'})",
              "unknown-column", "qtty"),
    "ambiguous value": ("target.merge(source, on).whenMatchedUpdate(set={'line_no': 'line_no'})",
                        "ambiguous-column", "line_no"),
    "column set": ("target.merge(source, on).whenMatchedUpdate(set={'qtty': 's.extra'})",
                   "unknown-column", "qtty"),
    "column set in the source": (
        "target.merge(source, on).whenMatchedUpdate(set={'s.extra': 's.extra'})",
        "unknown-column", "extra"),
    "field set": (
        "DeltaTable.forName(spark, 'orders').alias('t').merge(customers.alias('s'), "
        "'t.customer_id = s.customer_id').whenMatchedUpdate(set={'address.town': 's.country'})",
        "unknown-column", "town"),
    "new column set without evolution": (
        "target.merge(source, on).whenMatchedUpdate(set={'extra': 's.extra'})",
        "unknown-column", "extra"),
    "new column that the source has not": (
        "target.merge(source, on).withSchemaEvolution().whenMatchedUpdate(set={'zz': 's.extra'})",
        "unknown-column", "zz"),
    "column inserted": ("target.merge(source, on).whenNotMatchedInsert(values={'qtty': '1'})",
                        "unknown-column", "qtty"),
    "field inserted": (
        "DeltaTable.forName(spark, 'orders').alias('t').merge(customers.alias('s'), 't.customer_id"
        " = s.customer_id').whenNotMatchedInsert(values={'address.city': 's.country'})",
        "not-checked", "address.city"),
    "target in an insert": (
        "target.merge(source, on).whenNotMatchedInsert(values={'qty': 't.qty'})",
        "unknown-column", "t.qty"),
    "target in the condition of an insert": (
        "target.merge(like, on).whenNotMatchedInsertAll('t.qty > 1')", "unknown-column", "t.qty"),
    "source when it has no row": (
        "target.merge(source, on).whenNotMatchedBySourceUpdate(set={'qty': 's.extra'})",
        "unknown-column", "s.extra"),
    "source in the condition when it has no row": (
        "target.merge(source, on).whenNotMatchedBySourceDelete('s.extra = 1')",
        "unknown-column", "s.extra"),
    "update all from fewer": ("target.merge(narrow, on).whenMatchedUpdateAll()",
                              "unknown-column", "qty"),
    "insert all from fewer": ("target.merge(narrow, on).whenNotMatchedInsertAll()",
                              "unknown-column", "qty"),
    "field that the new column has not": (
        "target.merge(source, on).withSchemaEvolution().whenMatchedUpdate("
        "set={'address.town': 's.address.city'})", "unknown-column", "town"),
    "own column with a table in front, by evolution": (
        "target.merge(source, on).withSchemaEvolution().whenMatchedUpdate("
        "set={'t.extra': 's.extra'})", "unknown-column", "extra"),
    "twice in the source": (
        "target.merge(like.select('*', F.lit(1).alias('qty')), on).whenMatchedUpdateAll()",
        "ambiguous-column", "qty"),
    "a value that is no expression": (
        "target.merge(source, on).whenMatchedUpdate(set={'qty': 1})", "not-checked", "qty"),
    "nothing set": ("target.merge(source, on).whenMatchedUpdate('t.qty = 1')",
                    "not-checked", "set"),
    "no clause": ("target.merge(source, on)", "not-checked", "clause"),
}  # fmt: skip


@pytest.mark.parametrize("case", WRONG_MERGES)
def test_wrong_merge(job, case):
    body, rule, text = WRONG_MERGES[case]
    report = merge(job, f"{body}.execute()")
    assert [f.rule for f in report.findings if f.severity == "error"] == [rule], report
    assert text in report.findings[0].message, report


WRONG_SQL_MERGES = {
    "condition": ("ON t.order_id = s.nope WHEN MATCHED THEN DELETE", "unknown-column", "nope"),
    "clause": ("ON t.order_id = s.order_id WHEN MATCHED AND s.nope = 1 THEN DELETE",
               "unknown-column", "nope"),
    "value": ("ON t.order_id = s.order_id WHEN MATCHED THEN UPDATE SET qty = s.nope",
              "unknown-column", "nope"),
    "column": ("ON t.order_id = s.order_id WHEN MATCHED THEN UPDATE SET nope = 1",
               "unknown-column", "nope"),
    "insert": ("ON t.order_id = s.order_id WHEN NOT MATCHED THEN INSERT (order_id, nope) "
               "VALUES (s.order_id, 1)", "unknown-column", "nope"),
    "star": ("ON t.order_id = s.order_id WHEN MATCHED THEN UPDATE SET *",
             "unknown-column", "line_no"),
    "too few values": ("ON t.order_id = s.order_id WHEN NOT MATCHED THEN INSERT (order_id, qty) "
                       "VALUES (s.order_id)", "not-checked", "2 columns"),
    "join": ("ON t.order_id = s.customer_id WHEN MATCHED THEN DELETE",
             "undeclared-join", "orders.customer_id"),
}  # fmt: skip


@pytest.mark.parametrize("case", WRONG_SQL_MERGES)
def test_wrong_merge_in_sql(job, case):
    text, rule, named = WRONG_SQL_MERGES[case]
    report = merge(job, f'spark.sql("MERGE INTO order_items t USING orders s {text}")')
    assert rules(report) == [rule], report
    assert named in report.findings[0].message, report


def test_a_step_named_like_the_target_of_a_merge(job):
    report = merge(
        job,
        """spark.sql("WITH order_items AS (SELECT order_id FROM orders) MERGE INTO order_items t "
            "USING order_items s ON t.order_id = s.order_id WHEN MATCHED THEN DELETE")""",
    )
    assert rules(report) == ["not-checked"], report
    assert "WITH" in report.findings[0].message


def test_a_join_in_a_step_before_a_merge_is_seen_once(job):
    report = merge(
        job,
        """spark.sql("WITH c AS (SELECT o.order_id FROM orders o JOIN customers USING (customer_id)) "
            "MERGE INTO order_items t USING c ON t.order_id = c.order_id "
            "WHEN MATCHED THEN DELETE")""",
    )
    assert report.findings == (), report
    assert len(report.proven) == 2, report


def test_the_condition_of_a_merge_is_a_join(job, tmp_path):
    body = """(target.merge(source, "t.line_no = s.customer_id")
            .whenMatchedDelete()
            .execute())"""
    report = merge(job, body)
    assert rules(report) == ["undeclared-join"], report
    [finding] = report.findings
    assert finding.about == "order_items.line_no = orders.customer_id"
    assert finding.line == line_of(tmp_path, "target.merge(")


def test_a_finding_in_a_merge_names_the_line_of_its_clause(job, tmp_path):
    body = """(target.merge(source, on)
            .whenMatchedDelete("s.amount is null")
            .whenMatchedUpdate(set={"qty": "s.nope"})
            .execute())"""
    [finding] = merge(job, body).findings
    assert finding.line == line_of(tmp_path, "s.nope")


@pytest.mark.parametrize("last", ["return None", "return orders"])
def test_a_merge_that_is_never_executed(job, tmp_path, last):
    body = f"target.merge(source, on).whenMatchedDelete()\n        {last}"
    report = merge(job, body)
    assert rules(report) == ["not-checked"], report
    [finding] = report.findings
    assert "execute()" in finding.message
    assert finding.line == line_of(tmp_path, "target.merge(")


def test_a_merge_into_a_table_the_job_wrote(job):
    body = """orders.select("order_id", "amount").write.saveAsTable("made")
        made = DeltaTable.forName(spark, "made").alias("t")
        made.merge(source, on).whenMatchedUpdate(set={"COLUMN": "s.amount"}).execute()"""
    allow = {"undeclared-join": "one row per order on both sides"}
    source = MERGE.replace("BODY", body)
    assert job(source.replace("COLUMN", "amount"), allow=allow).ok
    report = job(source.replace("COLUMN", "customer_id"), allow=allow)
    assert "unknown-column" in rules(report), report


def test_how_parameters_are_bound(job):
    report = job(
        """
        def f(orders: DataFrame, x, tagged: Annotated[DataFrame, "table:customers"], spark,
              limit: int, day="2026-01-01", extra: DataFrame | None = None):
            assert (limit, day, extra) == (3, "2026-01-01", None)
            return x.select("qty"), tagged.select("country"), spark.table("orders")
        """,
        x="order_items",
        args={"limit": 3},
    )
    assert report.findings == (), str(report)
    assert report.bindings == (
        "orders <- orders (name)",
        "x <- order_items (test)",
        "tagged <- customers (annotation)",
    )


def test_a_mapping_beats_the_name_and_may_be_a_dict(job):
    source = (
        'def f(orders: DataFrame, args: DataFrame):\n    return orders.select("country"), args\n'
    )
    report = job(source, tables={"orders": "customers", "args": "orders"})
    assert report.findings == (), str(report)


def test_annotations_as_text(job):
    report = job(
        """
        def f(orders: "'DataFrame'", t: "Annotated[DataFrame, 'table:customers']", s: "NotImported" = 1):
            return orders.select("amount"), t.select("country")
        """
    )
    assert report.findings == (), str(report)


NOT_CHECKED = {
    "unbound frame": ("def f(df: DataFrame):\n    return df\n", {}, "df"),
    "unbound value": ("def f(orders: DataFrame, day):\n    return orders\n", {}, "day"),
    "a parameter named like a table, without annotation": (
        "def f(orders):\n    return orders\n", {}, "orders"),
    "no such parameter": (
        "def f(orders: DataFrame):\n    return orders\n", {"ordres": "orders"}, "ordres"),
    "nothing to check": ("def f(orders: DataFrame):\n    return 1\n", {}, "nothing"),
    "raises": ("def f(orders: DataFrame):\n    raise KeyError('boom')\n", {}, "boom"),
    "jvm": ("def f(spark: SparkSession):\n    return spark._jvm.acme.read('x')\n", {}, "readers"),
    "jvm of the context": (
        "from pyspark import SparkContext\n"
        "def f():\n    return SparkContext.getOrCreate()._jvm.acme.read('x')\n", {}, "readers"),
    "unsupported method": ("def f(orders: DataFrame):\n    return orders.rdd\n", {}, "rdd"),
    "java, though caught": (
        "def f(orders: DataFrame, spark):\n    try:\n        spark._jvm.x()\n"
        "    except Exception:\n        pass\n    return orders\n", {}, "readers"),
    "sql update": ("def f(spark: SparkSession):\n    spark.sql('UPDATE orders SET amount = 0')\n",
                   {}, "UPDATE"),
    "bad sql": ("def f(spark: SparkSession):\n    spark.sql('SELEC FROM (')\n", {}, "SQL"),
    "recursive sql": ("def f(spark: SparkSession):\n    spark.sql('WITH RECURSIVE t AS (SELECT 1 AS n "
                      "UNION ALL SELECT n + 1 FROM t) SELECT n FROM t')\n", {}, "recursive"),
    "pivot on data": ("def f(orders: DataFrame):\n    return orders.groupBy('order_id')"
                      ".pivot('customer_id').count()\n", {}, "pivot"),
    "a name that Spark makes up": (
        "def f(orders: DataFrame):\n    return orders.select('nope(amount)')\n", {}, "alias"),
    "exits": ("import sys\ndef f(orders: DataFrame):\n    sys.exit(0)\n", {}, "SystemExit"),
    "module fails": ("raise RuntimeError('at import')\ndef f(): pass\n", {}, "at import"),
    "no such function": ("def g(): pass\n", {}, "f"),
}  # fmt: skip


@pytest.mark.parametrize("case", NOT_CHECKED)
def test_not_checked_is_an_error(job, case):
    source, options, word = NOT_CHECKED[case]
    report = job(source, **options)
    assert rules(report) == ["not-checked"], str(report)
    assert word in report.findings[0].message
    assert not report.ok


@pytest.mark.parametrize(
    ("source", "options"),
    [
        ('def f(x: Annotated[DataFrame, "table:ordres"]):\n    return x\n', {}),
        ("def f(x):\n    return x\n", {"x": "ordres"}),
    ],
)
def test_binding_to_a_table_that_is_not_in_the_contract(job, source, options):
    report = job(source, **options)
    assert rules(report) == ["unknown-table"], str(report)
    assert "Did you mean orders?" in report.findings[0].message


def test_a_process_that_dies_is_not_a_pass(job):
    report = job("import os\ndef f(orders: DataFrame):\n    os._exit(0)\n")
    assert rules(report) == ["not-checked"]


def test_what_a_job_prints_does_not_disturb_the_report(job):
    report = job('def f(orders: DataFrame):\n    print("x" * 100000)\n    return orders\n')
    assert report.findings == ()


# Actions and opaque steps


def test_actions_return_something_the_job_can_use(job):
    report = job(
        """
        def f(orders: DataFrame, customers: DataFrame):
            newest = orders.agg(F.max("order_date").alias("d")).collect()[0]["d"]
            first = orders.select("amount").first()[0]
            for row in customers.take(2):
                row.country
            orders.show()
            assert not orders.isEmpty()
            return orders.filter(F.col("order_date") == newest).filter(F.lit(first) == 1)
        """
    )
    assert set(rules(report)) == {"action"}, str(report)
    assert len(report.findings) == 4


def test_opaque_steps_keep_their_schema_and_are_reported(job):
    source = """
        def f(orders: DataFrame, customers: DataFrame):
            made = orders.groupBy("customer_id").applyInPandas(lambda p: p, "customer_id long, z int")
            return made.select("COLUMN")
        """
    assert rules(job(source.replace("COLUMN", "z"))) == ["unknown"]
    assert rules(job(source.replace("COLUMN", "amount"))) == ["unknown", "unknown-column"]


def test_the_type_of_an_expression_is_not_made_up(job):
    report = job(
        """
        def f(orders: DataFrame):
            total = orders.agg(F.sum("amount").alias("s"), F.expr("sum(amount * 1.5)").alias("t"))
            assert total.dtypes == [("s", "decimal(28,2)"), ("t", "unknown")]
            return total
        """
    )
    assert rules(report) == ["unknown"], str(report)


# Entry points

READERS = """\
[tool.dazsqlcheck.readers]
"acme.lake.read_table" = "{0}"
"acme.lake.Client.read" = "{name}"
"acme.lake.latest_orders" = "orders"
"acme.lake.read_dataset" = "resolvers:resolve"
"""


def test_entry_points_of_a_library_that_is_not_installed(job, tmp_path):
    (tmp_path / "pyproject.toml").write_text(READERS, encoding="utf-8")
    (tmp_path / "resolvers.py").write_text("def resolve(zone, what):\n    return what\n")
    report = job(
        """
        from acme.lake import Client, latest_orders, read_dataset, read_table
        import acme.lake

        def f():
            a = read_table("customers").select("country")
            b = Client("prod").read(name="order_items").select("qty")
            c = latest_orders().select("amount")
            d = read_dataset("gold", what="gold.orders_v2").select("amount")
            return a, b, c, d, acme.lake.read_table("ordres")
        """
    )
    assert rules(report) == ["unknown-table"], str(report)
    assert "ordres" in report.findings[0].message


def test_entry_points_take_argument_names_from_the_library(job, tmp_path):
    (tmp_path / "pyproject.toml").write_text(READERS.replace('"{0}"', '"{name}"'))
    (tmp_path / "acme").mkdir()
    (tmp_path / "acme" / "__init__.py").write_text("VERSION = 1\n")
    (tmp_path / "acme" / "lake.py").write_text(
        "def read_table(zone, name='orders'):\n    raise RuntimeError('needs a JVM')\n"
        "class Client:\n    def read(self, name):\n        raise RuntimeError\n"
    )
    report = job(
        """
        from acme import VERSION
        from acme.lake import Client, read_table

        def f():
            return (read_table("gold").select("amount"), read_table("gold", "customers").select("country"),
                    Client().read("order_items").select("qty"))
        """
    )
    assert report.findings == (), str(report)


# A table's name and its location need have nothing in common.

LOCATIONS = ["abfss://sales@examplelake.dfs.core.windows.net/a/b-1", "dbfs:/a/b-1", "/mnt/a/b-1"]


@pytest.fixture(params=LOCATIONS)
def location(request, monkeypatch):
    """Store orders at a path that does not say so."""
    text = CONTRACT.replace(
        "- {property: aliases, value: [gold.orders_v2]}",
        f'- {{property: location, value: "{request.param}"}}',
    )
    assert text != CONTRACT
    monkeypatch.setattr("shop.CONTRACT", text)
    return request.param


@pytest.mark.parametrize("column, found", [("amount", []), ("amuont", ["unknown-column"])])
@pytest.mark.parametrize(
    "read",
    ["spark.read.format('delta').load(path)", "spark.sql(f'select * from delta.`{path}`')"],
)
def test_a_location_that_does_not_name_its_table(location, job, read, column, found):
    report = job(
        f"""
        def f(spark: SparkSession):
            path = "{location}/"
            return {read}.select("{column}")
        """
    )
    assert rules(report) == found, str(report)


@pytest.mark.parametrize("how", ["position", "name", "function"])
def test_an_entry_point_that_returns_a_location(location, job, tmp_path, how):
    folder = location.removesuffix("b-1")
    value = {
        "position": folder + "{0}",
        "name": folder + "{key}",
        "function": "resolvers:resolve",
    }[how]
    (tmp_path / "pyproject.toml").write_text(
        f'[tool.dazsqlcheck.readers]\n"lakelib.read" = "{value}"\n'
    )
    (tmp_path / "resolvers.py").write_text(f"def resolve(key):\n    return '{folder}' + key\n")
    (tmp_path / "lakelib.py").write_text("def read(key):\n    raise RuntimeError\n")
    source = """
        from lakelib import read

        def f():
            return read("KEY").select("amount")
        """
    report = job(source.replace("KEY", "b-1"))
    assert report.findings == (), str(report)
    report = job(source.replace("KEY", "b-2"))
    assert rules(report) == ["unknown-table"], str(report)
    assert f"stored at {folder}b-2" in report.findings[0].message


WRITERS = (
    READERS
    + """\
[tool.dazsqlcheck.writers]
"acme.lake.write_table" = "{1}"
"acme.lake.Client.save" = "gold.{name}"
"acme.lake.publish" = "resolvers:target"
"""
)


@pytest.mark.parametrize("column, found", [("amount", []), ("amuont", ["unknown-column"])])
@pytest.mark.parametrize(
    "written, back",
    [
        ('write_table(df, "staging")', 'read_table("staging")'),
        ('write_table(df, "staging", mode="append")', 'read_table("staging")'),
        ('write_table("overwrite", "staging", data=df)', 'read_table("staging")'),
        ('Client("prod").save(df, name="staging")', 'spark.table("gold.staging")'),
        ("publish(df, year=2026)", 'spark.read.load("/lake/2026")'),
    ],
)
def test_a_write_through_a_library_can_be_read_back(job, tmp_path, written, back, column, found):
    (tmp_path / "pyproject.toml").write_text(WRITERS, encoding="utf-8")
    (tmp_path / "resolvers.py").write_text("def target(df, year):\n    return f'/lake/{year}'\n")
    report = job(
        f"""
        from acme.lake import Client, publish, read_table, write_table

        def f(spark: SparkSession):
            df = read_table("orders").select("amount")
            {written}
            {back}.select("{column}")
        """
    )
    assert rules(report) == found, str(report)


def test_a_write_through_a_library_is_an_output(job, tmp_path):
    (tmp_path / "pyproject.toml").write_text(WRITERS, encoding="utf-8")
    source = """
        from acme.lake import read_table, write_table

        def f():
            df = read_table("orders")
            WRITE
        """
    assert rules(job(source.replace("WRITE", "write_table(df, 'copy')"))) == []
    report = job(source.replace("WRITE", "pass"))
    assert "nothing to check" in report.findings[0].message


@pytest.mark.parametrize(
    "call, message",
    [
        ("write_table('a', 'b')", "no DataFrame"),
        ("write_table(orders)", "no argument"),
        ("write_table('a', orders)", "is a DataFrame"),
    ],
)
def test_a_writer_that_is_called_otherwise_than_declared(job, tmp_path, call, message):
    (tmp_path / "pyproject.toml").write_text(WRITERS, encoding="utf-8")
    report = job(f"from acme.lake import write_table\ndef f(orders: DataFrame):\n    {call}\n")
    assert rules(report) == ["not-checked"], str(report)
    assert message in report.findings[0].message


def test_a_function_that_is_both_reader_and_writer_is_refused(job, tmp_path):
    text = WRITERS + '"acme.lake.read_table" = "{0}"\n'
    (tmp_path / "pyproject.toml").write_text(text, encoding="utf-8")
    with pytest.raises(dsc.DazsqlcheckError, match="read_table"):
        job("def f(orders: DataFrame):\n    return orders\n")


def test_what_a_function_does_not_use_need_not_be_declared(job, tmp_path):
    (tmp_path / "pyproject.toml").write_text(READERS, encoding="utf-8")
    report = job(
        """
        from typing import Optional
        from acme import settings
        from acme.lake import Config, location, read_table

        def other(config: Config | None, more: Optional[Config] = None):
            return location("orders")

        def f(orders: DataFrame, config: Config = None):
            return orders.select("amount")
        """
    )
    assert report.findings == (), str(report)


@pytest.mark.parametrize(
    "use",
    [
        "thing(1)", "thing.name", "thing['a']", "f'{thing}/x'", "str(thing)", "thing + 'a'",
        "'a' + thing", "'%s' % thing", "thing == 'a'", "thing != 'a'", "thing < 1", "not thing",
        "list(thing)", "len(thing)", "'a' in thing", "{thing: 1}", "F.lit(thing)",
        "orders.limit(thing)", "orders.select(thing)", "orders.filter(F.col('amount') > thing)",
        "isinstance(1, thing)", "open(thing)", "int(thing)", "range(thing)", "-thing",
        "spark.table(thing)", "type('A', (), {}) if thing else 1",
    ],
)  # fmt: skip
@pytest.mark.parametrize("caught", [False, True])
def test_using_more_of_a_replaced_library_than_declared(job, tmp_path, use, caught):
    (tmp_path / "pyproject.toml").write_text(READERS, encoding="utf-8")
    body = f"try:\n        {use}\n    except Exception:\n        pass" if caught else use
    report = job(
        "from acme.lake import thing\n"
        f"def f(spark: SparkSession, orders: DataFrame):\n    {body}\n    return orders\n"
    )
    assert "not-checked" in rules(report), str(report)
    message = report.findings[0].message
    assert "acme.lake.thing" in message
    assert "readers" in message
    assert "writers" in message


def test_an_undeclared_class_as_a_base(job, tmp_path):
    (tmp_path / "pyproject.toml").write_text(READERS, encoding="utf-8")
    report = job("from acme.lake import Job\nclass A(Job):\n    pass\ndef f():\n    pass\n")
    assert rules(report) == ["not-checked"]
    assert "acme.lake.Job" in report.findings[0].message


# What a star and a pivot give. The expected columns are those of Spark 4.3.

COLUMNS = {
    "alias.* after a join and a new column": (
        "o.join(c, F.col('o.customer_id') == F.col('c.customer_id'))"
        ".withColumn('v', F.lit(2)).select('o.*', 'v')",
        ["order_id", "customer_id", "amount", "v"],
    ),
    "alias.* after a filter on the new column": (
        "o.join(c, F.col('o.customer_id') == F.col('c.customer_id'))"
        ".withColumn('v', F.lit(2)).filter('v = 2').select(F.col('o.*'), 'v')",
        ["order_id", "customer_id", "amount", "v"],
    ),
    "alias.* of the joined side": (
        "o.join(c, 'customer_id').withColumn('v', F.lit(2)).select('c.*')",
        ["customer_id", "country"],
    ),
    "alias.* leaves out new columns": (
        "o.withColumn('v', F.lit(2)).withColumn('amount', F.lit(1)).select('o.*')",
        ["order_id", "customer_id"],
    ),
    "alias.* leaves out renamed and dropped columns": (
        "o.withColumnRenamed('amount', 'a').drop('customer_id').select('o.*')",
        ["order_id"],
    ),
    "alias.* leaves out what a select computed": (
        "o.select('order_id', F.lit(1).alias('amount')).select('o.*')",
        ["order_id"],
    ),
    "alias.* after a group": (
        "o.groupBy('order_id').agg(F.sum('amount').alias('amount')).select('o.*')",
        ["order_id"],
    ),
    "names written with an alias": (
        "o.join(c, 'customer_id').select('o.order_id', F.col('c.country'))",
        ["order_id", "country"],
    ),
    "a field of an alias": (
        "orders.alias('x').filter(\"x.address.zip = '1'\").select('x.address.city')",
        ["city"],
    ),
    "a field of an alias in a join": (
        "orders.alias('x').join(c, F.col('x.customer_id') == F.col('c.customer_id'))"
        ".select('x.address.city', 'c.country')",
        ["city", "country"],
    ),
    "a field": ("orders.select('address.city')", ["city"]),
    "field.*": (
        "orders.select(F.from_json('Ship Mode', 'a struct<b:int,c:int>').alias('p')).select('p.a.*')",
        ["b", "c"],
    ),
    "struct.*": ("orders.select('order_id', 'address.*')", ["order_id", "city", "zip"]),
    "alias.struct.*": ("orders.alias('x').select('x.address.*')", ["city", "zip"]),
    "from_json.*": (
        "orders.select('order_id', F.from_json('Ship Mode', 'a bigint, b string').alias('p'))"
        ".select('order_id', 'p.*')",
        ["order_id", "a", "b"],
    ),
    "pivot": (
        "orders.groupBy(F.year('order_date').alias('y')).pivot('order_id', [1, 2])"
        ".agg(F.countDistinct('customer_id'))",
        ["y", "1", "2"],
    ),
    "pivot of one named aggregate": (
        "orders.groupBy('customer_id').pivot('order_id', ['a', 'b']).agg(F.sum('amount').alias('q'))",
        ["customer_id", "a", "b"],
    ),
    "pivot of two aggregates": (
        "orders.groupBy('customer_id').pivot('order_id', ['a']).agg(F.sum('amount').alias('q'),"
        " F.max('order_date'))",
        ["customer_id", "a_q", "a_max(order_date)"],
    ),
    "pivot by a method": (
        "orders.groupBy('customer_id').pivot('order_id', ['a']).sum('amount')",
        ["customer_id", "a"],
    ),
    "pivot by count": (
        "orders.groupBy('customer_id').pivot('order_id', ['a']).count()",
        ["customer_id", "a"],
    ),
}


@pytest.mark.parametrize("case", COLUMNS)
def test_columns_are_those_of_spark(job, case):
    query, expected = COLUMNS[case]
    report = job(
        f"""
        def f(orders: DataFrame, customers: DataFrame):
            o = orders.select("order_id", "customer_id", "amount").alias("o")
            c = customers.alias("c")
            result = {query}
            assert result.columns == {expected}, result.columns
            return result.select(*[F.col(f"`{{name}}`") for name in result.columns])
        """
    )
    assert report.findings == (), str(report)


@pytest.mark.parametrize(
    "query, rule",
    [
        ("orders.select('nope.*')", "unknown-column"),
        ("orders.select('amount.*')", "unknown-column"),
        ("orders.alias('o').alias('x').select('o.*')", "unknown-column"),
        ("orders.alias('x').select('x.address.town')", "unknown-column"),
        ("orders.select(F.from_json('Ship Mode', 'a bigint').alias('p')).select('p.b')",
         "unknown-column"),
        ("orders.groupBy('customer_id').pivot('order_id', [1]).agg(F.sum('amuont'))",
         "unknown-column"),
        ("orders.groupBy('customer_id').pivot('order_id', [1]).sum('amount').select('2')",
         "unknown-column"),
    ],
)  # fmt: skip
def test_a_star_or_pivot_that_spark_refuses(job, query, rule):
    report = job(f"def f(orders: DataFrame):\n    return {query}\n")
    assert rules(report) == [rule], str(report)


# Spark knows the names that a SELECT gives after WHERE, but not in it.


@pytest.mark.parametrize(
    "query, found",
    [
        ("SELECT amount AS paid FROM orders WHERE paid = 1", ["paid"]),
        ("SELECT amount AS Paid FROM orders WHERE pAID = 1", ["paid"]),
        ("SELECT o.amount AS paid FROM orders o WHERE o.order_id = 1 AND abs(paid) = 1", ["paid"]),
        ("SELECT s.x FROM (SELECT amount AS x FROM orders WHERE x = 1) s", ["x"]),
        ("SELECT count(*) AS n FROM orders WHERE n = 1", ["n"]),
        (
            "SELECT amount AS customer_id FROM orders WHERE customer_id = 1 UNION ALL "
            "SELECT weight AS customer_id FROM parcels WHERE customer_id = 1",
            ["customer_id"],
        ),
        ("SELECT s.x FROM (SELECT amount AS x FROM orders) s WHERE x = 1", []),
        ("SELECT amount AS customer_id FROM orders WHERE customer_id = 1", []),
        ("SELECT upper(country) AS country FROM customers WHERE country = 'PT'", []),
        ("SELECT amount AS paid, paid + 1 AS more FROM orders", []),
        ("SELECT customer_id AS who, sum(amount) AS s FROM orders GROUP BY who HAVING s > 1", []),
        ("SELECT amount AS paid FROM orders ORDER BY paid", []),
    ],
)
def test_a_new_name_is_not_known_in_where(job, query, found):
    report = job(
        f"def f(spark: SparkSession):\n    return spark.sql({query!r})\n",
    )
    assert rules(report) == ["unknown-column"] * len(found), str(report)
    assert all(name in report.findings[0].message.lower() for name in found), str(report)


# Allowing a finding


def test_an_undeclared_join_is_allowed_with_a_reason(job):
    source = 'def f(orders: DataFrame, parcels: DataFrame):\n    return parcels.join(orders, "order_id")\n'
    report = job(source, allow={"undeclared-join": "parcels has no key yet"})
    report.assert_ok()
    assert [f.severity for f in report.findings] == ["allowed"]
    assert "parcels has no key yet" in str(report)


TWO_JOINS = """
    def f(orders: DataFrame, parcels: DataFrame, items):
        a = parcels.withColumn("day", F.to_date("weight"))
        a.join(orders, (a.order_id == orders.order_id) & (F.col("day") == orders.order_date))
        return parcels.join(items, "order_id")
    """
FIRST = "parcels.order_id = orders.order_id and day (computed) = orders.order_date"


@pytest.mark.parametrize(
    "name",
    [
        FIRST,
        "orders.order_date = day (computed)  AND  Orders.order_id = parcels.order_id",
    ],
)
def test_one_join_is_allowed_by_its_columns(job, name):
    report = job(TWO_JOINS, allow={"undeclared-join": {name: "by day"}}, items="order_items")
    assert [f.severity for f in report.findings] == ["allowed", "error"], str(report)
    assert report.findings[0].reason == "by day"
    assert FIRST in report.findings[0].message


def test_part_of_a_join_does_not_allow_it(job):
    allow = {"undeclared-join": {"parcels.order_id = orders.order_id": "by day"}}
    report = job(TWO_JOINS, allow=allow, items="order_items")
    assert rules(report) == ["undeclared-join", "many-to-many", "unused-allow"], str(report)
    assert "parcels.order_id = orders.order_id" in report.findings[2].message


@pytest.mark.parametrize(
    "join, name",
    [
        ("orders.crossJoin(parcels)", "no condition"),
        ("orders.join(parcels, orders.amount > parcels.weight)", "no equality"),
        ("orders.join(parcels, orders.order_id.cast('string') == parcels.order_id)",
         "CAST(order_id AS STRING) (computed) = parcels.order_id"),
    ],
)  # fmt: skip
def test_other_joins_are_allowed_by_what_the_report_says(job, join, name):
    source = f"def f(orders: DataFrame, parcels: DataFrame):\n    return {join}\n"
    assert name in job(source).findings[0].message
    report = job(source, allow={"many-to-many": {name: "meant"}})
    assert [f.severity for f in report.findings] == ["allowed"], str(report)


def test_an_allowance_that_matches_nothing_is_reported(job, recwarn):
    report = job("def f(orders: DataFrame):\n    return orders\n", allow={"undeclared-join": "old"})
    assert rules(report) == ["unused-allow"]
    report.assert_ok()


@pytest.mark.parametrize(
    "allow",
    [
        {"unknown-column": "x"},
        {"nope": "x"},
        {"undeclared-join": " "},
        {"undeclared-join": {}},
        {"undeclared-join": {"a.b = c.d": ""}},
        {"action": {"count()": "x"}},
    ],
)
def test_what_cannot_be_allowed(contract, allow):
    with pytest.raises(ValueError, match="allow"):
        dsc.check("jobs:f", contract, allow=allow)


# Calling check


def test_a_function_imported_with_real_pyspark(job, tmp_path, monkeypatch, contract):
    pytest.importorskip("pyspark")
    assert not job('def f(orders: DataFrame):\n    return orders.select("amuont")\n').ok
    import importlib

    monkeypatch.delitem(__import__("sys").modules, "jobs", raising=False)
    jobs = importlib.import_module("jobs")
    try:
        assert "sqlframe" not in jobs.DataFrame.__module__
        assert rules(dsc.check(jobs.f, contract)) == ["unknown-column"]
    finally:
        del __import__("sys").modules["jobs"]


@pytest.mark.parametrize("target", [lambda x: x, "jobs.f", len, 3])
def test_functions_that_cannot_be_checked(contract, target):
    with pytest.raises((TypeError, ValueError)):
        dsc.check(target, contract)


def test_nothing_reads_storage_or_starts_java(job, monkeypatch):
    monkeypatch.setenv("JAVA_HOME", "/nonexistent")
    monkeypatch.setenv("PATH", "")
    assert job(SHAPES["session in, reads inside"].replace("COLUMN", "amount")).ok


def test_subqueries_in_subqueries_are_read_once_each(job):
    query = "SELECT * FROM orders"
    for number in range(12):
        query = f"SELECT * FROM ({query}) x{number}"
    started = time.monotonic()
    report = job(f"def f(spark: SparkSession):\n    return spark.sql('{query}')\n")
    assert report.findings == ()
    assert time.monotonic() - started < 60  # it took hours when each column read all below it
