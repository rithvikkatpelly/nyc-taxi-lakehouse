"""Show what is in bronze and how common each data problem is, per month.

    python src/profile_bronze.py

Read-only. Use it to choose the cleaning rules and quality limits for silver. One
trip can have several problems, so the percentages overlap.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from config import BRONZE_TRIPS
from spark_session import get_spark

PROBLEMS = {
    "no passenger count": "passenger_count IS NULL",
    "0 passengers": "passenger_count = 0",
    "distance is 0 or less": "trip_distance <= 0",
    "distance over 200 miles": "trip_distance > 200",
    "negative fare": "fare_amount < 0",
    "dropoff before pickup": "tpep_dropoff_datetime < tpep_pickup_datetime",
    "dropoff equals pickup": "tpep_dropoff_datetime = tpep_pickup_datetime",
    "pickup outside the file's month": "date_format(tpep_pickup_datetime, 'yyyy-MM') <> _batch_month",
}
TRIP_KEY = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID", "fare_amount"]


def profile(bronze: DataFrame) -> DataFrame:
    """One row per month: the row count, then the percentage of rows with each problem."""
    percentages = [
        F.round(100 * F.avg(F.when(F.expr(condition), 1).otherwise(0)), 3).alias(name)
        for name, condition in PROBLEMS.items()
    ]
    return bronze.groupBy("_batch_month").agg(F.count("*").alias("rows"), *percentages)


def repeated_keys(bronze: DataFrame) -> DataFrame:
    """Per month, how many rows a deduplication on TRIP_KEY would remove."""
    return (
        bronze.groupBy("_batch_month", *TRIP_KEY).count()
        .groupBy("_batch_month").agg(F.sum(F.col("count") - 1).alias("repeated"))
    )


def main(table: Path = BRONZE_TRIPS) -> None:
    spark = get_spark("profile-bronze")
    bronze = spark.read.format("delta").load(str(table))
    months = profile(bronze).join(repeated_keys(bronze), "_batch_month").orderBy("_batch_month").collect()

    width = max(map(len, PROBLEMS)) + 2
    print(f"{'':{width}}" + "".join(f"{row['_batch_month']:>12}" for row in months))
    print(f"{'rows':{width}}" + "".join(f"{row['rows']:>12,}" for row in months))
    for name in PROBLEMS:
        print(f"{name:{width}}" + "".join(f"{row[name]:>11.3f}%" for row in months))
    print(f"{'repeated trip keys (rows)':{width}}" + "".join(f"{row['repeated']:>12,}" for row in months))
    print(f"\nTotal: {sum(row['rows'] for row in months):,} rows")
    spark.stop()


if __name__ == "__main__":
    main()
