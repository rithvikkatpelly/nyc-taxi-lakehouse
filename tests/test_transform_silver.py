from decimal import Decimal
from functools import reduce

import pytest

from config import Month
from helpers import bronze_trips, zones
from lake import replace_month
from transform_silver import split, transform_month

JAN, FEB = Month(2024, 1), Month(2024, 2)


def union(*frames):
    return reduce(lambda a, b: a.unionByName(b), frames)


@pytest.mark.parametrize("overrides, reason", [
    ({"PULocationID": "CAST(NULL AS INT)"}, "missing_key"),
    ({"tpep_dropoff_datetime": "TIMESTAMP_NTZ '2024-01-15 08:00:00'"}, "dropoff_not_after_pickup"),
    ({"tpep_dropoff_datetime": "TIMESTAMP_NTZ '2024-01-15 08:30:00'"}, "dropoff_not_after_pickup"),
    ({"tpep_dropoff_datetime": "TIMESTAMP_NTZ '2024-01-16 08:00:00'"}, "longer_than_12_hours"),
    ({"trip_distance": "0.0D"}, "distance_not_positive"),
    ({"trip_distance": "200.1D", "tpep_dropoff_datetime": "TIMESTAMP_NTZ '2024-01-15 14:30:00'"},
     "distance_over_200_miles"),
    ({"trip_distance": "25.1D"}, "speed_over_100_mph"),  # in 15 minutes
    ({"fare_amount": "-3.0D"}, "negative_fare"),
    ({"fare_amount": "1000.01D"}, "fare_over_1000"),
    ({"tpep_pickup_datetime": "TIMESTAMP_NTZ '2023-12-31 23:59:00'",
      "tpep_dropoff_datetime": "TIMESTAMP_NTZ '2024-01-01 00:10:00'"}, "pickup_outside_month"),
])
def test_each_rule_quarantines_with_its_reason(spark, overrides, reason):
    silver, quarantine = split(bronze_trips(spark, **overrides), zones(spark))
    assert silver.count() == 0
    assert quarantine.first()["reasons"] == [reason]


def test_a_row_keeps_all_of_its_reasons(spark):
    _, quarantine = split(bronze_trips(spark, trip_distance="0.0D", fare_amount="-3.0D"), zones(spark))
    assert quarantine.first()["reasons"] == ["distance_not_positive", "negative_fare"]


def test_limits_themselves_are_allowed(spark):
    edge = bronze_trips(spark, trip_distance="200.0D", fare_amount="1000.0D",
                        tpep_dropoff_datetime="TIMESTAMP_NTZ '2024-01-15 20:30:00'")
    silver, quarantine = split(edge, zones(spark))
    assert (silver.count(), quarantine.count()) == (1, 0)


@pytest.mark.parametrize("passengers, expected", [("2L", True), ("0L", False), ("CAST(NULL AS BIGINT)", False)])
def test_unknown_passenger_count_is_marked_not_quarantined(spark, passengers, expected):
    silver, _ = split(bronze_trips(spark, passenger_count=passengers), zones(spark))
    assert silver.first()["has_passenger_count"] is expected


def test_duplicates_keep_one_copy_and_quarantine_the_rest(spark):
    bronze = union(
        bronze_trips(spark, 2, total_amount="10.0D"),
        bronze_trips(spark, 1, total_amount="12.0D"),
        bronze_trips(spark, 1, fare_amount="7.0D"),
    )
    silver, quarantine = split(bronze, zones(spark))
    assert sorted(r["total_amount"] for r in silver.collect()) == [Decimal("1.00"), Decimal("12.00")]
    assert [r["reasons"] for r in quarantine.collect()] == [["duplicate"], ["duplicate"]]


def test_refunded_trip_is_kept_and_marked(spark):
    bronze = union(
        bronze_trips(spark, 1, fare_amount="10.0D"),
        bronze_trips(spark, 1, fare_amount="-10.0D"),
        bronze_trips(spark, 1, fare_amount="7.0D"),
    )
    silver, quarantine = split(bronze, zones(spark))
    assert {float(r["fare_amount"]): r["is_reversed"] for r in silver.collect()} == {10.0: True, 7.0: False}
    assert [r["reasons"] for r in quarantine.collect()] == [["negative_fare"]]


def test_derived_columns(spark):
    row = split(bronze_trips(spark, trip_distance="5.0D", fare_amount="20.0D", tip_amount="5.0D",
                             payment_type="1L"), zones(spark))[0].first()
    assert (row["trip_minutes"], row["speed_mph"], row["tip_pct"]) == (15.0, 20.0, 25.0)
    assert (str(row["pickup_date"]), row["pickup_hour"]) == ("2024-01-15", 8)


@pytest.mark.parametrize("overrides", [{"payment_type": "2L"}, {"fare_amount": "0.0D"}])
def test_no_tip_percentage_for_cash_or_a_zero_fare(spark, overrides):
    assert split(bronze_trips(spark, **overrides), zones(spark))[0].first()["tip_pct"] is None


def test_zone_names_are_added_and_unknown_zones_are_kept(spark):
    row = split(bronze_trips(spark, PULocationID="132", DOLocationID="999"), zones(spark))[0].first()
    assert (row["pickup_borough"], row["pickup_zone"]) == ("Queens", "JFK Airport")
    assert (row["dropoff_zone_id"], row["dropoff_zone"]) == (999, None)


def test_rerun_gives_the_same_rows_and_leaves_other_months_alone(spark, tmp_path):
    bronze, silver, quarantine = (tmp_path / name for name in ("bronze", "silver", "quarantine"))
    january = union(bronze_trips(spark, 2), bronze_trips(spark, 1, fare_amount="7.0D"),
                    bronze_trips(spark, 1, fare_amount="-1.0D"))
    february = bronze_trips(spark, 1, "2024-02", tpep_pickup_datetime="TIMESTAMP_NTZ '2024-02-01 10:00:00'",
                            tpep_dropoff_datetime="TIMESTAMP_NTZ '2024-02-01 10:05:00'")
    replace_month(january, bronze, JAN)
    replace_month(february, bronze, FEB)

    def run(month):
        return transform_month(spark, month, zones(spark), bronze, silver, quarantine)

    def contents():
        return sorted(map(str, spark.read.format("delta").load(str(silver)).collect()))

    first = run(JAN)
    run(FEB)
    before = contents()
    assert first == run(JAN) == (4, 2, 2)
    assert contents() == before
    assert len(before) == 3


def test_month_missing_from_bronze_is_an_error(spark, tmp_path):
    replace_month(bronze_trips(spark), tmp_path / "bronze", JAN)
    with pytest.raises(ValueError, match="2024-02 is not in bronze"):
        transform_month(spark, FEB, zones(spark), tmp_path / "bronze", tmp_path / "s", tmp_path / "q")
