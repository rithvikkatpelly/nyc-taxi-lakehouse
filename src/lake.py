"""Reading and replacing one month of a Delta table."""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import Month


def read_month(spark: SparkSession, table: Path, month: Month) -> DataFrame:
    return spark.read.format("delta").load(str(table)).where(month.partition_filter)


def replace_month(frame: DataFrame, table: Path, month: Month) -> None:
    """Make frame the only content of this month's partition, in one transaction.

    Other months are untouched. Running it again gives the same result, because the
    old rows are replaced rather than added to.
    """
    (
        frame.withColumn("year", F.lit(month.year))
        .withColumn("month", F.lit(month.month))
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", month.partition_filter)
        .partitionBy("year", "month")
        .save(str(table))
    )
