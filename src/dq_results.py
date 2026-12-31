"""The table that keeps the outcome of every data quality check."""
from __future__ import annotations

from dataclasses import astuple, dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DQ_RESULTS, FAILED, NO_HISTORY, PASSED, Month  # noqa: F401


@dataclass(frozen=True)
class CheckResult:
    check: str             # what was checked, such as "range"
    column: str | None     # None if the check is about the whole table
    status: str            # PASSED, FAILED or NO_HISTORY
    expected: str
    observed: str
    failed_rows: int | None = None  # None if the check does not count rows
    # For charts: the measured number and the range it should be in.
    value: float | None = None
    low: float | None = None
    high: float | None = None

    def __post_init__(self) -> None:
        for name in ("value", "low", "high"):  # Spark refuses whole numbers in a DOUBLE column
            if (number := getattr(self, name)) is not None:
                object.__setattr__(self, name, float(number))

    def __str__(self) -> str:
        subject = f"{self.check} of {self.column}" if self.column else self.check
        return f"{subject}: expected {self.expected}, found {self.observed}"


SCHEMA = ("check STRING, column STRING, status STRING, expected STRING, observed STRING, "
          "failed_rows LONG, value DOUBLE, low DOUBLE, high DOUBLE")


def save_results(spark: SparkSession, results: list[CheckResult], layer: str, month: Month,
                 table: Path = DQ_RESULTS) -> None:
    """Replace the results of one layer and month, so the table always shows the latest run."""
    (
        spark.createDataFrame([astuple(result) for result in results], SCHEMA)
        .select(
            F.lit(layer).alias("layer"),
            "*",
            F.current_timestamp().alias("checked_at"),
            F.lit(month.year).alias("year"),
            F.lit(month.month).alias("month"),
        )
        .coalesce(1)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{month.partition_filter} AND layer = '{layer}'")
        .partitionBy("year", "month")
        .save(str(table))
    )


def read_results(spark: SparkSession, table: Path = DQ_RESULTS) -> DataFrame:
    return spark.read.format("delta").load(str(table))
