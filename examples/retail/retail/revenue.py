"""Revenue reports."""

from acme.lake import read_table, write_table
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

VALID = ["paid", "shipped", "delivered"]


def net_amount() -> F.Column:
    return F.col("quantity") * F.col("unit_price") - F.coalesce(F.col("discount"), F.lit(0))


def order_totals(orders: DataFrame, order_lines: DataFrame) -> DataFrame:
    """One row per valid order, with its value in the order's currency."""
    totals = order_lines.groupBy("order_id").agg(
        F.sum(net_amount()).alias("order_value"),
        F.sum("quantity").alias("units"),
        F.countDistinct("product_id").alias("products"),
    )
    return (
        orders.filter(F.col("status").isin(VALID))
        .join(totals, on="order_id", how="inner")
        .withColumn("order_date", F.to_date("ordered_at"))
    )


def build_daily_revenue(spark: SparkSession, start_date: str) -> None:
    """Revenue in euro per day and country, written to the gold layer."""
    orders = read_table("orders").where(F.col("ordered_at") >= start_date)
    totals = order_totals(orders, read_table("order_lines"))
    rates = read_table("fx_rates")
    customers = read_table("customers").select("customer_id", "country_code")

    in_euro = (
        totals.alias("t")
        .join(
            F.broadcast(rates).alias("r"),
            (F.col("t.currency") == F.col("r.currency"))
            & (F.col("t.order_date") == F.col("r.rate_date")),
            "left",
        )
        .withColumn("value_eur", F.col("t.order_value") * F.coalesce("r.rate_to_eur", F.lit(1)))
        .select("t.*", "value_eur")
    )
    daily = (
        in_euro.join(customers, "customer_id", "left")
        .groupBy("order_date", "country_code")
        .agg(
            F.sum("value_eur").cast("decimal(18,2)").alias("revenue_eur"),
            F.count("*").alias("orders"),
        )
        .fillna({"country_code": "??"})
        .orderBy("order_date", "country_code")
    )
    write_table(daily, "daily_revenue")


def category_sales(order_lines: DataFrame, products: DataFrame, categories: DataFrame) -> DataFrame:
    """Sales per category, under the name of the parent category."""
    parents = categories.select(
        F.col("category_id").alias("parent_id"), F.col("category_name").alias("parent_name")
    )
    return (
        order_lines.join(products, order_lines["product_id"] == products["product_id"])
        .drop(products["product_id"])
        .join(categories, "category_id", "left")
        .join(parents, F.col("parent_category_id") == F.col("parent_id"), "left")
        .groupBy(F.coalesce("parent_name", "category_name").alias("department"), "category_name")
        .agg(F.sum(net_amount()).alias("sales"), F.avg("unit_price").alias("average_price"))
        .withColumn("share", F.col("sales") / F.sum("sales").over(Window.partitionBy("department")))
    )


def revenue_vs_payments(spark: SparkSession) -> DataFrame:
    """Orders whose payments do not add up to their value."""
    lines = read_table("order_lines").groupBy("order_id").agg(F.sum(net_amount()).alias("due"))
    paid = (
        read_table("payments")
        .filter("status = 'settled'")
        .groupBy("order_id")
        .agg(F.sum("amount").alias("paid"), F.max("paid_at").alias("last_paid_at"))
    )
    return (
        read_table("orders")
        .join(lines, "order_id")
        .join(paid, "order_id", "left")
        .na.fill(0, subset=["paid"])
        .withColumn("difference", F.col("due") - F.col("paid"))
        .where(F.abs("difference") > 0.01)
        .select("order_id", "customer_id", "status", "due", "paid", "difference", "last_paid_at")
    )
