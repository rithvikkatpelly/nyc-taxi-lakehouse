from datetime import datetime, timedelta, timezone
from functools import reduce

import pytest
from pyspark.sql import functions as F

from config import Month
from dq_results import FAILED, NO_HISTORY, PASSED
from helpers import bronze_trips, zones
from lake import replace_month
from observability import (
    Metrics, check_daily_volume, check_drift, check_load_freshness, check_monthly_volume,
    check_newest_month, monthly_metrics, observe_bronze, observe_silver, trips_per_day,
)
from transform_silver import transform_month

NOW = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
# The real row counts of 2024.
COUNTS_2024 = {Month(2024, i): rows for i, rows in enumerate([
    2_964_624, 3_007_526, 3_582_628, 3_514_289, 3_723_833, 3_539_193,
    3_076_903, 2_979_183, 3_633_030, 3_833_771, 3_646_369, 3_668_371], start=1)}
# Their quarantine rate, average fare and card tip rate.
METRICS_2024 = {Month(2024, i): Metrics(*values) for i, values in enumerate([
    (3.28, 18.49, 22.62), (3.60, 18.41, 22.60), (4.05, 19.15, 22.40), (2.91, 19.45, 22.32),
    (2.91, 20.13, 22.13), (3.20, 19.94, 22.01), (3.42, 20.15, 21.55), (3.82, 20.37, 21.40),
    (4.16, 20.65, 21.72), (4.02, 20.36, 21.97), (3.80, 19.74, 22.02), (4.13, 20.39, 22.17)], start=1)}
JULY = Month(2024, 7)


# Freshness

@pytest.mark.parametrize("age, expected", [
    (timedelta(hours=1), PASSED), (timedelta(days=35), PASSED), (timedelta(days=36), FAILED)])
def test_load_freshness(age, expected):
    assert check_load_freshness(NOW - age, NOW, max_age_days=35).status == expected


def test_newest_month_allows_for_the_publication_delay():
    assert check_newest_month(Month(2026, 9), NOW).status == PASSED
    assert check_newest_month(Month(2026, 8), NOW).status == FAILED


# Monthly volume

@pytest.mark.parametrize("month", range(7, 13))
def test_real_months_pass(month):
    assert check_monthly_volume(COUNTS_2024, Month(2024, month)).status == PASSED


@pytest.mark.parametrize("factor", [0.5, 2])
def test_half_or_double_month_fails(factor):
    counts = COUNTS_2024 | {JULY: int(COUNTS_2024[JULY] * factor)}
    assert check_monthly_volume(counts, JULY).status == FAILED


def test_months_without_enough_history_do_not_count_as_passed():
    result = check_monthly_volume(COUNTS_2024, Month(2024, 6))
    assert result.status == NO_HISTORY
    assert "only 5 of them" in result.observed


def test_a_gap_in_the_history_is_not_filled_with_older_months():
    counts = {m: rows for m, rows in COUNTS_2024.items() if m != Month(2024, 9)}
    assert check_monthly_volume(counts, Month(2024, 12)).status == NO_HISTORY


def test_later_months_do_not_change_the_answer():
    earlier = {m: rows for m, rows in COUNTS_2024.items() if m <= JULY}
    assert check_monthly_volume(COUNTS_2024, JULY) == check_monthly_volume(earlier, JULY)


# Daily volume

def test_file_cut_off_a_week_early_passes_monthly_but_fails_daily():
    full = COUNTS_2024[Month(2024, 9)]
    days = {day: full // 30 for day in range(1, 24)}  # September 24 to 30 are missing
    counts = COUNTS_2024 | {Month(2024, 9): sum(days.values())}

    assert check_monthly_volume(counts, Month(2024, 9)).status == PASSED
    result = check_daily_volume(days, Month(2024, 9))
    assert result.status == FAILED
    assert result.observed.startswith("7 days below that: 2024-09-24, 2024-09-25")


def test_quiet_holiday_is_normal_but_a_nearly_empty_day_is_not():
    days = dict.fromkeys(range(1, 32), 100_000)
    december = Month(2024, 12)
    assert check_daily_volume(days | {25: 40_000}, december).status == PASSED
    assert check_daily_volume(days | {25: 5_000}, december).status == FAILED


def test_trips_per_day_ignores_dates_outside_the_month(spark):
    rows = bronze_trips(spark, 2).unionByName(
        bronze_trips(spark, 1, tpep_pickup_datetime="TIMESTAMP_NTZ '2002-12-31 23:00:00'"))
    assert trips_per_day(rows, Month(2024, 1)) == {15: 2}


# Drift

STEADY = {Month(2024, i): Metrics(3.5, 19.0, 21.0) for i in range(1, 7)}


def drift(july: Metrics) -> dict[str, str]:
    return {r.check: r.status for r in check_drift(STEADY | {JULY: july}, JULY)}


def test_small_changes_after_steady_months_are_not_drift():
    assert set(drift(Metrics(4.0, 20.0, 22.0)).values()) == {PASSED}


@pytest.mark.parametrize("july, check", [
    (Metrics(7.0, 19.0, 21.0), "quarantine rate drift"),
    (Metrics(3.5, 25.0, 21.0), "average fare drift"),
    (Metrics(3.5, 19.0, 12.0), "card tip rate drift"),
])
def test_each_metric_is_watched_on_its_own(july, check):
    results = drift(july)
    assert results.pop(check) == FAILED
    assert set(results.values()) == {PASSED}


@pytest.mark.parametrize("month", range(7, 13))
def test_real_months_do_not_drift(month):
    results = check_drift(METRICS_2024, Month(2024, month))
    assert {r.status for r in results} == {PASSED}


def test_drift_needs_history_too():
    results = check_drift(STEADY, Month(2024, 6))
    assert {r.status for r in results} == {NO_HISTORY}


# Everything together, on Delta tables

@pytest.fixture
def tables(spark, tmp_path):
    """January 2024 in bronze, silver and quarantine: 2 trips a day, one of them bad."""
    january = Month(2024, 1)
    rows = reduce(lambda a, b: a.unionByName(b), [
        bronze_trips(spark, 1, tpep_pickup_datetime=f"TIMESTAMP_NTZ '2024-01-{day:02d} 10:00:00'",
                     tpep_dropoff_datetime=f"TIMESTAMP_NTZ '2024-01-{day:02d} 10:15:00'",
                     fare_amount=f"{fare}.0D", tip_amount="2.0D")
        for day in range(1, 32) for fare in (10, -5)
    ]).coalesce(1).withColumn("_ingested_at", F.expr("TIMESTAMP '2026-12-01 00:00:00 UTC'"))
    names = {name: tmp_path / name for name in ("bronze", "silver", "quarantine")}
    replace_month(rows, names["bronze"], january)
    transform_month(spark, january, zones(spark), *names.values())
    return list(names.values())


def test_all_checks_on_a_delta_table(spark, tables):
    bronze, silver, quarantine = tables
    january = Month(2024, 1)
    results = observe_bronze(spark, january, bronze, now=NOW, live=True)
    assert {r.check: r.status for r in results} == {
        "load freshness": PASSED, "right month": PASSED, "monthly volume": NO_HISTORY,
        "daily volume": PASSED, "newest month": FAILED}
    assert results[0].observed == "loaded 28 days ago, on 2026-12-01"
    assert {r.check: r.status for r in observe_silver(spark, january, silver, quarantine)} == {
        "quarantine rate": FAILED, "quarantine rate drift": NO_HISTORY,
        "average fare drift": NO_HISTORY, "card tip rate drift": NO_HISTORY}
    with pytest.raises(ValueError, match="2024-02 is not in bronze"):
        observe_bronze(spark, Month(2024, 2), bronze, now=NOW)


def test_metrics_on_a_delta_table(spark, tables):
    _, silver, quarantine = tables
    january = Month(2024, 1)
    assert monthly_metrics(spark, january, silver, quarantine) == {january: Metrics(50.0, 10.0, 20.0)}
