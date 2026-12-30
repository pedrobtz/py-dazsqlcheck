"""What is known about each customer."""

from acme.lake import location, read_table
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


def segment_at_order(orders: DataFrame, customer_history: DataFrame) -> DataFrame:
    """The segment a customer was in when they ordered."""
    o, h = orders.alias("o"), customer_history.alias("h")
    return o.join(
        h,
        (F.col("o.customer_id") == F.col("h.customer_id"))
        & (F.col("o.ordered_at") >= F.col("h.valid_from"))
        & (F.col("o.ordered_at") < F.coalesce(F.col("h.valid_to"), F.lit("9999-12-31"))),
        "left",
    ).select("o.order_id", "o.customer_id", "h.segment", "o.ordered_at")


def first_and_last_order(orders: DataFrame) -> DataFrame:
    """The first and the latest order of each customer, side by side."""
    by_time = Window.partitionBy("customer_id").orderBy(F.col("ordered_at"))
    ranked = orders.withColumn("n", F.row_number().over(by_time)).withColumn(
        "from_end", F.row_number().over(by_time.orderBy(F.desc("ordered_at")))
    )
    first = ranked.filter("n = 1").select(
        "customer_id",
        F.col("order_id").alias("first_order_id"),
        F.col("channel").alias("first_channel"),
    )
    last = ranked.filter("from_end = 1").select(
        "customer_id",
        F.col("order_id").alias("last_order_id"),
        F.col("ordered_at").alias("last_ordered_at"),
    )
    return first.join(last, "customer_id")


def refresh_customer_summary(spark: SparkSession, full: bool = False) -> None:
    """Bring the summary of every customer up to date with a MERGE."""
    orders = read_table("orders").filter(~F.col("status").isin("cancelled"))
    customers = read_table("customers")
    activity = orders.groupBy("customer_id").agg(
        F.count("order_id").alias("orders"),
        F.max("ordered_at").alias("last_ordered_at"),
        F.collect_set("channel").alias("channels"),
    )
    summary = (
        customers.join(activity, "customer_id", "left")
        .withColumn("orders", F.coalesce("orders", F.lit(0)))
        .withColumn(
            "status",
            F.when(F.col("orders") == 0, "prospect")
            .when(F.datediff(F.current_date(), "last_ordered_at") > 365, "lapsed")
            .otherwise("active"),
        )
        .select("customer_id", "country_code", "orders", "last_ordered_at", "status")
    )
    if full:
        summary.write.format("delta").mode("overwrite").save(location("customer_summary"))
        return
    target = DeltaTable.forPath(spark, location("customer_summary"))
    (
        target.alias("t")
        .merge(summary.alias("s"), "t.customer_id = s.customer_id")
        .whenMatchedUpdateAll(condition="t.orders <> s.orders or t.status <> s.status")
        .whenNotMatchedInsertAll()
        .execute()
    )


@F.udf(returnType=T.StringType())
def email_domain(email):
    return email.split("@")[-1].lower() if email else None


def duplicate_accounts(customers: DataFrame) -> DataFrame:
    """Pairs of accounts that look like the same person."""
    c = customers.select(
        "customer_id",
        F.lower(F.trim("last_name")).alias("last_name"),
        F.substring("first_name", 1, 1).alias("initial"),
        email_domain("email").alias("domain"),
        "country_code",
    )
    a, b = c.alias("a"), c.alias("b")
    same = [F.col(f"a.{k}") == F.col(f"b.{k}") for k in ("last_name", "initial", "domain")]
    return a.join(b, [*same, F.col("a.customer_id") < F.col("b.customer_id")]).select(
        F.col("a.customer_id").alias("customer_id"),
        F.col("b.customer_id").alias("duplicate_id"),
        "a.country_code",
    )


def customers_without_orders(customers: DataFrame, orders: DataFrame) -> DataFrame:
    """Opted-in customers who never ordered."""
    return customers.filter("marketing_opt_in").join(orders, "customer_id", "left_anti")
