"""Stock levels, and what has to be ordered."""

import logging

from acme.lake import read_table
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

log = logging.getLogger(__name__)


class StockReport:
    """Stock per product and store."""

    def __init__(self, spark: SparkSession, cover_days: int = 14):
        self.spark = spark
        self.cover_days = cover_days
        self.movements = read_table("stock_movements")
        self.products = read_table("products")
        self.stores = read_table("stores")

    def on_hand(self) -> DataFrame:
        return self.movements.groupBy("product_id", "store_id").agg(
            F.sum("quantity").alias("on_hand"), F.max("moved_at").alias("last_moved_at")
        )

    def daily_sales(self) -> DataFrame:
        sold = self.movements.filter(
            (self.movements.reason == "sale")
            & (self.movements.moved_at >= F.date_sub(F.current_date(), 28))
        )
        return sold.groupBy("product_id", "store_id").agg(
            (-F.sum("quantity") / 28).alias("sold_per_day")
        )

    def reorder(self) -> DataFrame:
        stock = self.on_hand().join(self.daily_sales(), ["product_id", "store_id"], "left")
        return (
            stock.withColumn("needed", F.col("sold_per_day") * self.cover_days)
            .where("on_hand < needed")
            .join(self.products, "product_id")
            .join(self.stores, stock.store_id == self.stores.store_id)
            .select(
                self.stores.store_name,
                "sku",
                "product_name",
                "on_hand",
                F.ceil(F.col("needed") - F.col("on_hand")).alias("to_order"),
            )
        )


def reorder_report(spark: SparkSession) -> DataFrame:
    return StockReport(spark).reorder()


def stock_history(spark: SparkSession, product_ids: list[int] | None = None) -> DataFrame:
    """Running stock after each movement."""
    moves = read_table("stock_movements")
    if product_ids:
        moves = moves.filter(moves.product_id.isin(product_ids))
    if moves.isEmpty():
        log.warning("no movements")
        return moves.withColumn("stock_after", F.lit(0))
    running = (
        Window.partitionBy("product_id", "store_id")
        .orderBy("moved_at", "movement_id")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return moves.withColumn("stock_after", F.sum("quantity").over(running))


def product_attributes(products: DataFrame) -> DataFrame:
    """One row per product and attribute."""
    return products.select("product_id", F.explode("attributes").alias("name", "value")).filter(
        F.col("value") != ""
    )
