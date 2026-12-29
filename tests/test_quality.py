from functools import reduce

from config import Month
from helpers import bronze_trips, zones
from quality import check_bronze, check_silver
from transform_silver import split

FEB = Month(2023, 2)


def february(spark, days=28):
    """One valid trip on each of the first days of February 2023."""
    return reduce(lambda a, b: a.unionByName(b), [
        bronze_trips(spark, 1, "2023-02",
                     tpep_pickup_datetime=f"TIMESTAMP_NTZ '2023-02-{day:02d} 10:00:00'",
                     tpep_dropoff_datetime=f"TIMESTAMP_NTZ '2023-02-{day:02d} 10:05:00'")
        for day in range(1, days + 1)
    ]).coalesce(1)


def test_good_month_passes(spark):
    bronze = february(spark)
    assert check_bronze(bronze, FEB, min_rows=28) == []
    assert check_silver(split(bronze, zones(spark))[0], 1, FEB) == []


def test_partial_file_fails(spark):
    assert check_bronze(february(spark, 3), FEB, min_rows=28) == ["only 3 rows, expected at least 28"]


def test_wrong_file_fails(spark):
    problems = check_bronze(february(spark, 3), Month(2023, 3), min_rows=1)
    assert len(problems) == 1 and "wrong file" in problems[0]


def test_missing_days_and_too_many_bad_rows_are_both_reported(spark):
    silver, _ = split(february(spark, 19), zones(spark))
    assert check_silver(silver, 2, FEB) == [
        "trips on 19 days, but the month has 28",
        "9.5% of rows quarantined, the limit is 5.0%",
    ]


def test_bad_rows_in_silver_are_caught(spark):
    silver, _ = split(february(spark), zones(spark))
    broken = silver.unionByName(silver.limit(1)).unionByName(silver.limit(1).selectExpr(
        "* EXCEPT (trip_distance)", "-1.0D AS trip_distance"))
    assert check_silver(broken, 0, FEB) == ["1 rows with impossible distances", "2 duplicate trips"]


def test_empty_silver_fails(spark):
    assert check_silver(split(february(spark, 1), zones(spark))[0].limit(0), 5, FEB) == ["no rows"]
