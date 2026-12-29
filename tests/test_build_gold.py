from datetime import date
from decimal import Decimal
from functools import reduce

import pytest

from build_gold import airport_trips, build_month, daily_zone_stats, hourly_demand
from config import Month
from helpers import bronze_trips, zones
from lake import replace_month
from transform_silver import split

JAN, FEB = Month(2024, 1), Month(2024, 2)


def silver(spark, *trips):
    """Silver rows from (pickup time, overrides) pairs. Each trip lasts 30 minutes."""
    frames = [
        bronze_trips(spark, 1, pickup[:7], tpep_pickup_datetime=f"TIMESTAMP_NTZ '{pickup}'",
                     tpep_dropoff_datetime=f"TIMESTAMP_NTZ '{pickup}' + INTERVAL 30 MINUTES", **overrides)
        for pickup, overrides in trips
    ]
    return split(reduce(lambda a, b: a.unionByName(b), frames), zones(spark))[0]


def test_daily_zone_stats(spark):
    rows = daily_zone_stats(silver(
        spark,
        ("2024-01-15 08:00:00", {"PULocationID": "132", "fare_amount": "20.0D", "tip_amount": "4.0D", "total_amount": "30.1D"}),
        ("2024-01-15 09:00:00", {"PULocationID": "132", "fare_amount": "40.0D", "payment_type": "2L", "total_amount": "50.2D"}),
        ("2024-01-15 09:00:00", {"PULocationID": "161"}),
    )).where("pickup_zone_id = 132").collect()

    assert len(rows) == 1
    row = rows[0]
    assert (row["pickup_date"], row["pickup_zone"]) == (date(2024, 1, 15), "JFK Airport")
    assert (row["trips"], row["revenue"], float(row["avg_fare"])) == (2, Decimal("80.30"), 30.0)
    # The cash trip has no recorded tip, so it must not pull the tip rate down.
    assert (row["card_trips"], row["card_fares"], row["card_tips"]) == (1, Decimal("20.00"), Decimal("4.00"))


def test_refunded_trip_counts_as_a_trip_but_not_as_revenue(spark):
    trip = {"fare_amount": "10.0D", "total_amount": "15.0D"}
    refund = {"fare_amount": "-10.0D", "total_amount": "-15.0D"}
    row = daily_zone_stats(silver(
        spark, ("2024-01-15 08:00:00", trip), ("2024-01-15 08:00:00", refund), ("2024-01-15 09:00:00", trip),
    )).first()
    assert (row["trips"], row["revenue"]) == (2, Decimal("15.00"))


def test_hourly_demand_counts_how_often_each_weekday_occurred(spark):
    rows = hourly_demand(silver(
        spark,
        ("2024-01-01 08:00:00", {}), ("2024-01-08 08:00:00", {}), ("2024-01-08 17:00:00", {}),  # Mondays
        ("2024-01-07 08:00:00", {}),  # Sunday
    )).orderBy("weekday", "pickup_hour").collect()
    assert [tuple(r) for r in rows] == [(1, 8, 2, 2), (1, 17, 2, 1), (7, 8, 1, 1)]


def test_trip_between_airports_counts_for_both(spark):
    rows = airport_trips(silver(
        spark,
        ("2024-01-15 08:00:00", {"PULocationID": "132", "DOLocationID": "138"}),
        ("2024-01-15 08:00:00", {"PULocationID": "161", "DOLocationID": "161"}),
    )).collect()
    assert {(r["airport"], r["direction"], r["trips"], r["avg_minutes"]) for r in rows} == {
        ("JFK", "from airport", 1, 30.0), ("LGA", "to airport", 1, 30.0)}


def test_rebuild_replaces_one_month_only(spark, tmp_path):
    table, gold = tmp_path / "silver", tmp_path / "gold"

    def trips_per_month():
        return {tuple(r) for r in spark.read.format("delta").load(str(gold / "daily_zone_stats"))
                .groupBy("month").sum("trips").collect()}

    replace_month(silver(spark, ("2024-01-15 08:00:00", {}), ("2024-01-15 09:00:00", {})), table, JAN)
    replace_month(silver(spark, ("2024-02-15 08:00:00", {})), table, FEB)
    build_month(spark, JAN, table, gold)
    build_month(spark, FEB, table, gold)
    build_month(spark, FEB, table, gold)
    assert trips_per_month() == {(1, 2), (2, 1)}

    replace_month(silver(spark, ("2024-01-15 08:00:00", {})), table, JAN)
    build_month(spark, JAN, table, gold)
    assert trips_per_month() == {(1, 1), (2, 1)}


def test_month_missing_from_silver_is_an_error(spark, tmp_path):
    replace_month(silver(spark, ("2024-01-15 08:00:00", {})), tmp_path / "silver", JAN)
    with pytest.raises(ValueError, match="2024-02 is not in silver"):
        build_month(spark, FEB, tmp_path / "silver", tmp_path / "gold")
