"""Clean one or more months of bronze into silver, and quarantine the bad rows.

    python src/transform_silver.py --month 2024-01 2024-02 2024-03

Every bronze row ends up in exactly one place: silver, or quarantine with the
reasons it was rejected. The row counts are checked after each month.
"""
from __future__ import annotations

import argparse
from pathlib import Path
from typing import NamedTuple

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from config import BRONZE_TRIPS, LANDING, QUARANTINE_TRIPS, SILVER_TRIPS, ZONES_FILE, Month
from lake import read_month, replace_month
from spark_session import get_spark

MONEY = "DECIMAL(10,2)"  # exact cents; adding up decimals has no rounding drift

# bronze column -> (silver column, type)
COLUMNS = {
    "VendorID": ("vendor_id", "INT"),
    "tpep_pickup_datetime": ("pickup_at", "TIMESTAMP_NTZ"),
    "tpep_dropoff_datetime": ("dropoff_at", "TIMESTAMP_NTZ"),
    "passenger_count": ("passenger_count", "INT"),
    "trip_distance": ("trip_distance", "DOUBLE"),
    "RatecodeID": ("rate_code_id", "INT"),
    "store_and_fwd_flag": ("store_and_fwd_flag", "STRING"),
    "PULocationID": ("pickup_zone_id", "INT"),
    "DOLocationID": ("dropoff_zone_id", "INT"),
    "payment_type": ("payment_type", "INT"),
    "fare_amount": ("fare_amount", MONEY),
    "extra": ("extra", MONEY),
    "mta_tax": ("mta_tax", MONEY),
    "tip_amount": ("tip_amount", MONEY),
    "tolls_amount": ("tolls_amount", MONEY),
    "improvement_surcharge": ("improvement_surcharge", MONEY),
    "total_amount": ("total_amount", MONEY),
    "congestion_surcharge": ("congestion_surcharge", MONEY),
    "airport_fee": ("airport_fee", MONEY),
    "cbd_congestion_fee": ("cbd_congestion_fee", MONEY),
    "_source_file": ("_source_file", "STRING"),
    "_batch_month": ("_batch_month", "STRING"),
}

# Two rows with the same values in all of these are the same trip.
TRIP_KEY = ["pickup_at", "dropoff_at", "pickup_zone_id", "dropoff_zone_id", "fare_amount"]

# reason -> condition that rejects a row. A row can match several.
#
# A missing or zero passenger count is not here. It affects about 10% of trips that
# are otherwise fine, so those stay in silver and are marked by has_passenger_count.
RULES = {
    "missing_key": " OR ".join(f"{column} IS NULL" for column in TRIP_KEY),
    "dropoff_not_after_pickup": "dropoff_at <= pickup_at",
    "longer_than_12_hours": "timestampdiff(MINUTE, pickup_at, dropoff_at) > 720",
    "distance_not_positive": "trip_distance <= 0",
    "distance_over_200_miles": "trip_distance > 200",
    # trip_distance / hours > 100, rearranged so that nothing is divided by zero.
    "speed_over_100_mph": """dropoff_at > pickup_at AND
        trip_distance * 3600 > 100 * timestampdiff(SECOND, pickup_at, dropoff_at)""",
    "negative_fare": "fare_amount < 0",
    "fare_over_1000": "fare_amount > 1000",
    "pickup_outside_month": "date_format(pickup_at, 'yyyy-MM') <> _batch_month",
}
DUPLICATE = "duplicate"
CREDIT_CARD = 1


class Result(NamedTuple):
    bronze: int
    silver: int
    quarantined: int


def rename_and_cast(bronze: DataFrame) -> DataFrame:
    return bronze.select([
        F.col(old).cast(data_type).alias(new) for old, (new, data_type) in COLUMNS.items()
    ])


def with_reasons(trips: DataFrame) -> DataFrame:
    """Add reasons: an array that is empty for a good row."""
    # when() without otherwise() gives NULL if the condition is false or NULL, and
    # array_compact removes the NULLs.
    checks: list[Column] = [F.when(F.expr(rule), F.lit(reason)) for reason, rule in RULES.items()]
    return trips.withColumn("reasons", F.array_compact(F.array(*checks)))


def mark_duplicates(trips: DataFrame) -> DataFrame:
    """Give every copy of a trip after the first the reason "duplicate".

    Only good rows are compared. The order is fixed by the row's own content, so a
    re-run always keeps the same copy.
    """
    is_good = F.size("reasons") == 0
    content = F.xxhash64(*[c for c in trips.columns if c != "reasons"])
    copies = Window.partitionBy(is_good, *TRIP_KEY).orderBy(F.desc("total_amount"), content)
    return (
        trips.withColumn("_copy", F.row_number().over(copies))
        .withColumn("reasons", F.when(is_good & (F.col("_copy") > 1), F.array(F.lit(DUPLICATE)))
                    .otherwise(F.col("reasons")))
        .drop("_copy")
    )


def mark_reversed(trips: DataFrame) -> DataFrame:
    """Add is_reversed: true if a negative row cancels this trip's charge.

    TLC records a refund or a dispute as a second row with the same trip and the
    negated fare.
    """
    same_trip = [c for c in TRIP_KEY if c != "fare_amount"]
    charge_and_refund = Window.partitionBy(*same_trip, F.abs("fare_amount"))
    has_refund = F.coalesce(F.min("fare_amount").over(charge_and_refund) < 0, F.lit(False))
    return trips.withColumn("is_reversed", has_refund)


def add_details(trips: DataFrame) -> DataFrame:
    """Add the columns that analysts would otherwise compute themselves."""
    seconds = F.expr("timestampdiff(SECOND, pickup_at, dropoff_at)")
    return trips.select(
        "*",
        F.to_date("pickup_at").alias("pickup_date"),
        F.hour("pickup_at").alias("pickup_hour"),
        F.round(seconds / 60, 2).alias("trip_minutes"),
        F.round(F.col("trip_distance") / (seconds / 3600), 2).alias("speed_mph"),
        # Cash tips are not recorded, so a percentage only makes sense for card trips.
        F.when(
            (F.col("payment_type") == CREDIT_CARD) & (F.col("fare_amount") > 0),
            F.round(100 * F.col("tip_amount").cast("double") / F.col("fare_amount").cast("double"), 2),
        ).alias("tip_pct"),
        F.coalesce(F.col("passenger_count") > 0, F.lit(False)).alias("has_passenger_count"),
    )


def add_zone_names(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Left joins, so a trip with an unknown zone number is kept without a name."""
    for side in ("pickup", "dropoff"):
        names = zones.select(
            F.col("LocationID").cast("int").alias(f"{side}_zone_id"),
            F.col("Borough").alias(f"{side}_borough"),
            F.col("Zone").alias(f"{side}_zone"),
        )
        trips = trips.join(F.broadcast(names), f"{side}_zone_id", "left")
    return trips


def read_zones(spark: SparkSession, landing: Path = LANDING) -> DataFrame:
    return spark.read.option("header", True).csv(str(landing / ZONES_FILE))


def split(bronze: DataFrame, zones: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (silver, quarantine) for one month of bronze."""
    checked = mark_reversed(mark_duplicates(with_reasons(rename_and_cast(bronze))))
    good = checked.where(F.size("reasons") == 0).drop("reasons")
    bad = checked.where(F.size("reasons") > 0).drop("is_reversed")
    return add_zone_names(add_details(good), zones), bad


def transform_month(spark: SparkSession, month: Month, zones: DataFrame,
                    bronze_table: Path = BRONZE_TRIPS, silver_table: Path = SILVER_TRIPS,
                    quarantine_table: Path = QUARANTINE_TRIPS) -> Result:
    bronze = read_month(spark, bronze_table, month)
    bronze_rows = bronze.count()
    if bronze_rows == 0:
        raise ValueError(f"{month} is not in bronze. Run: python src/ingest_bronze.py --month {month}")

    silver, quarantine = split(bronze, zones)
    replace_month(quarantine, quarantine_table, month)
    replace_month(silver, silver_table, month)

    result = Result(
        bronze_rows,
        read_month(spark, silver_table, month).count(),
        read_month(spark, quarantine_table, month).count(),
    )
    if result.silver + result.quarantined != result.bronze:
        raise RuntimeError(f"{month}: rows were lost or added: {result}")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean bronze into silver.")
    parser.add_argument("--month", nargs="+", type=Month.parse, required=True, metavar="YYYY-MM")
    args = parser.parse_args()

    spark = get_spark("transform-silver")
    zones = read_zones(spark)
    for month in args.month:
        result = transform_month(spark, month, zones)
        print(f"{month}: {result.silver:,} rows in silver, {result.quarantined:,} quarantined "
              f"({100 * result.quarantined / result.bronze:.2f}%)")
    spark.stop()


if __name__ == "__main__":
    main()
