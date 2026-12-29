"""Build the business tables from silver, one month at a time.

    python src/build_gold.py --month 2024-01 2024-02 2024-03

Only the given months are rebuilt. Every table is therefore stored per month, with
counts next to the averages so that months can be combined correctly.
"""
from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from config import GOLD, SILVER_TRIPS, Month
from lake import read_month, replace_month
from spark_session import get_spark

AIRPORTS = {1: "EWR", 132: "JFK", 138: "LGA"}  # taxi zone number -> airport


def revenue() -> Column:
    """A reversed trip took place, so it counts as a trip, but the money was given back."""
    kept = F.when(F.col("is_reversed"), F.lit(0).cast("decimal(10,2)")).otherwise(F.col("total_amount"))
    return F.sum(kept).alias("revenue")


def daily_zone_stats(silver: DataFrame) -> DataFrame:
    """Trips, revenue, fares and card tips per day and pickup zone.

    The tip rate is card_tips / card_fares. Averaging each trip's own percentage
    would let a one-cent fare with a normal tip outweigh hundreds of other trips.
    """
    is_card = F.col("tip_pct").isNotNull()
    return silver.groupBy("pickup_date", "pickup_zone_id", "pickup_borough", "pickup_zone").agg(
        F.count("*").alias("trips"),
        revenue(),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.count("tip_pct").alias("card_trips"),
        F.sum(F.when(is_card, F.col("fare_amount"))).alias("card_fares"),
        F.sum(F.when(is_card, F.col("tip_amount"))).alias("card_tips"),
    )


def hourly_demand(silver: DataFrame) -> DataFrame:
    """Trips per weekday and hour. Divide trips by days for a typical hour.

    A month has four Mondays or five, so trips alone would make some weekdays look
    busier than they are.
    """
    by_day = silver.withColumn("weekday", F.weekday("pickup_date") + 1)  # 1 = Monday
    days = by_day.groupBy("weekday").agg(F.count_distinct("pickup_date").alias("days"))
    return (
        by_day.groupBy("weekday", "pickup_hour").agg(F.count("*").alias("trips"))
        .join(F.broadcast(days), "weekday")
        .select("weekday", "pickup_hour", "days", "trips")
    )


def airport_trips(silver: DataFrame) -> DataFrame:
    """Trips from and to each airport per day. A trip between two airports counts for both."""
    names = F.create_map(*[F.lit(x) for pair in AIRPORTS.items() for x in pair])
    rides = [
        silver.where(F.col(zone).isin(*AIRPORTS))
        .select("pickup_date", names[F.col(zone)].alias("airport"), F.lit(direction).alias("direction"),
                "fare_amount", "total_amount", "is_reversed", "trip_minutes")
        for zone, direction in (("pickup_zone_id", "from airport"), ("dropoff_zone_id", "to airport"))
    ]
    return rides[0].unionByName(rides[1]).groupBy("pickup_date", "airport", "direction").agg(
        F.count("*").alias("trips"),
        revenue(),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_minutes"), 1).alias("avg_minutes"),
    )


TABLES = {
    "daily_zone_stats": daily_zone_stats,
    "hourly_demand": hourly_demand,
    "airport_trips": airport_trips,
}


def build_month(spark: SparkSession, month: Month, silver_table: Path = SILVER_TRIPS,
                gold: Path = GOLD) -> dict[str, int]:
    """Rebuild one month of every gold table; return the rows written to each."""
    silver = read_month(spark, silver_table, month)
    trips = silver.count()
    if trips == 0:
        raise ValueError(f"{month} is not in silver. Run: python src/transform_silver.py --month {month}")

    rows = {}
    for name, build in TABLES.items():
        replace_month(build(silver).coalesce(1), gold / name, month)
        rows[name] = read_month(spark, gold / name, month).count()

    # Both of these tables cover every trip, so their totals must match silver.
    for name in ("daily_zone_stats", "hourly_demand"):
        total = read_month(spark, gold / name, month).agg(F.sum("trips")).first()[0]
        if total != trips:
            raise RuntimeError(f"{month}: {name} covers {total} trips but silver has {trips}")
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Build gold tables from silver.")
    parser.add_argument("--month", nargs="+", type=Month.parse, required=True, metavar="YYYY-MM")
    args = parser.parse_args()

    spark = get_spark("build-gold")
    for month in args.month:
        rows = build_month(spark, month)
        print(f"{month}: " + ", ".join(f"{name} {count:,} rows" for name, count in rows.items()))
    spark.stop()


if __name__ == "__main__":
    main()
