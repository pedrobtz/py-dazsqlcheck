"""Clickstream."""

from functools import reduce

from acme.lake import read_table
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

PAYLOAD = StructType(
    [
        StructField("campaign_id", LongType()),
        StructField("order_id", LongType()),
        StructField("value", DoubleType()),
        StructField("referrer", StringType()),
    ]
)


def parse(web_events: DataFrame) -> DataFrame:
    return web_events.withColumn("p", F.from_json("payload", PAYLOAD)).select(
        "event_id", "visitor_id", "customer_id", "event_type", "event_at", "page_url", "p.*"
    )


def sessions(web_events: DataFrame, gap_minutes: int = 30) -> DataFrame:
    """Group each visitor's events into sessions."""
    w = Window.partitionBy("visitor_id").orderBy("event_at")
    gap = F.unix_timestamp("event_at") - F.unix_timestamp(F.lag("event_at").over(w))
    return (
        web_events.withColumn("is_new", (gap.isNull() | (gap > gap_minutes * 60)).cast("int"))
        .withColumn("session_no", F.sum("is_new").over(w))
        .groupBy("visitor_id", "session_no")
        .agg(
            F.min("event_at").alias("started_at"),
            F.max("event_at").alias("ended_at"),
            F.count("*").alias("events"),
            F.max(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("converted"),
        )
    )


def campaign_performance(spark: SparkSession) -> DataFrame:
    """Orders and revenue that followed a click on a campaign."""
    events = parse(read_table("web_events"))
    clicks = events.filter(F.col("event_type") == "click").select(
        "visitor_id", "campaign_id", F.col("event_at").alias("clicked_at")
    )
    purchases = events.filter(events.event_type == "purchase").select(
        "visitor_id", "order_id", "value", F.col("event_at").alias("purchased_at")
    )
    attributed = (
        purchases.join(clicks, "visitor_id")
        .where(F.expr("clicked_at between purchased_at - interval 7 days and purchased_at"))
        .withColumn(
            "rank",
            F.row_number().over(Window.partitionBy("order_id").orderBy(F.col("clicked_at").desc())),
        )
        .filter(F.col("rank") == 1)
        .drop("rank")
    )
    campaigns = read_table("campaigns")
    return (
        campaigns.join(attributed, "campaign_id", "left")
        .groupBy("campaign_id", "campaign_name", "budget")
        .agg(F.countDistinct("order_id").alias("orders"), F.sum("value").alias("revenue"))
        .withColumn("return_on_spend", F.round(F.col("revenue") / F.col("budget"), 2))
    )


def funnel(web_events: DataFrame) -> DataFrame:
    """Visitors per day at each step."""
    return (
        web_events.groupBy(F.to_date("event_at").alias("day"))
        .pivot("event_type", ["view", "click", "basket", "purchase"])
        .agg(F.countDistinct("visitor_id"))
        .withColumn("conversion", F.col("purchase") / F.col("view"))
    )


def activity_feed(spark: SparkSession) -> DataFrame:
    """Everything a customer did, from three sources."""
    sources = {
        "order": (read_table("orders"), "ordered_at", "order_id"),
        "event": (read_table("web_events").dropna(subset=["customer_id"]), "event_at", "event_id"),
        "signup": (read_table("customers"), "created_at", "customer_id"),
    }
    parts = [
        df.select(
            "customer_id",
            F.lit(kind).alias("kind"),
            F.col(at).alias("happened_at"),
            F.col(key).cast("string").alias("source_id"),
        )
        for kind, (df, at, key) in sources.items()
    ]
    return reduce(DataFrame.unionByName, parts).orderBy("customer_id", F.desc("happened_at"))
