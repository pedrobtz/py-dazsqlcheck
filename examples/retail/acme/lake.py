"""Reads and writes Acme's tables. Jobs know a table by name; `location` knows where it is."""

from pyspark.sql import DataFrame, SparkSession

from acme.locations import location

__all__ = ["location", "read_table", "write_table"]


def read_table(name: str) -> DataFrame:
    """Open a table."""
    spark = SparkSession.getActiveSession()
    return spark.read.format("delta").load(location(name))


def write_table(df: DataFrame, name: str, mode: str = "overwrite") -> None:
    """Replace a table, or append to it."""
    df.write.format("delta").mode(mode).option("mergeSchema", "true").save(location(name))
