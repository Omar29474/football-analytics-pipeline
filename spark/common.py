"""Shared Spark helpers (paths + session)."""
import os

from pyspark.sql import SparkSession

BRONZE = os.getenv("BRONZE_DIR", "/data/bronze")
SILVER = os.getenv("SILVER_DIR", "/data/silver")
GOLD = os.getenv("GOLD_DIR", "/data/gold")


def get_spark(app_name: str) -> SparkSession:
    """Local-mode Spark session sized for a laptop."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
