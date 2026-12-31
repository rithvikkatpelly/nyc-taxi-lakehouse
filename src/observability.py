"""Checks that need history or a clock, which a data contract cannot express.

Used by quality.py. On bronze:

    load freshness    was this month loaded recently?
    right month       are the trips from the month that the file is named after?
    monthly volume    is the row count in line with the 6 months before?
    daily volume      does every day of the month have a plausible number of trips?
    newest month      has the newest month arrived? (only with LIVE_DATA=true)

On silver:

    quarantine rate   were too many rows rejected?
    drift             do the quarantine rate, average fare and card tip rate look like
                      the 6 months before?
"""
from __future__ import annotations

import calendar
import os
import statistics
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import BRONZE_TRIPS, QUARANTINE_TRIPS, SILVER_TRIPS, Month
from dq_results import FAILED, NO_HISTORY, PASSED, CheckResult
from lake import read_month

HISTORY_MONTHS = 6
MAX_DEVIATIONS = 3
# The pipeline runs monthly, so an older load means that a run was missed.
MAX_LOAD_AGE_DAYS = int(os.getenv("MAX_LOAD_AGE_DAYS", "35"))
# 2024 is history, so by default nobody waits for a new month. With live data, TLC
# publishes a month about two months after it ends.
LIVE_DATA = os.getenv("LIVE_DATA", "false").lower() == "true"
PUBLICATION_DELAY_MONTHS = 3
# Holidays and storms are quiet, but not this quiet. A day far below the median means
# that part of the file is missing.
MIN_SHARE_OF_MEDIAN_DAY = 0.25
# 2024 ranges from 2.9% to 4.2%. Unlike drift, this also works without any history.
MAX_QUARANTINED_PCT = 5.0
# 2024 never has more than 0.002% of pickups outside the file's month.
MIN_IN_MONTH_PCT = 99.0
# Changes smaller than this share of the average never count as drift.
# Without this, July 2024 would fail: its card tip rate fell from about 22.4% to 21.6%,
# which is 3.2 standard deviations after six very similar months.
SMALLEST_DRIFT = {"quarantined_pct": 0.25, "average_fare": 0.10, "card_tip_pct": 0.10}


@dataclass(frozen=True)
class Metrics:
    """What a month of trips looks like in three numbers."""

    quarantined_pct: float
    average_fare: float
    card_tip_pct: float


def status(passed: bool) -> str:
    return PASSED if passed else FAILED


def check_load_freshness(loaded_at: datetime, now: datetime,
                         max_age_days: int = MAX_LOAD_AGE_DAYS) -> CheckResult:
    age = now - loaded_at
    return CheckResult("load freshness", None, status(age <= timedelta(days=max_age_days)),
                       f"loaded in the last {max_age_days} days",
                       f"loaded {age.days} days ago, on {loaded_at:%Y-%m-%d}",
                       value=age / timedelta(days=1), high=max_age_days)


def check_newest_month(newest: Month, now: datetime) -> CheckResult:
    due = Month(now.year, now.month).minus(PUBLICATION_DELAY_MONTHS)
    return CheckResult("newest month", None, status(newest >= due), f"{due} or later", str(newest))


def check_right_month(in_month: int, rows: int, month: Month) -> CheckResult:
    share = 100 * in_month / rows
    return CheckResult("right month", None, status(share >= MIN_IN_MONTH_PCT),
                       f"at least {MIN_IN_MONTH_PCT}% of pickups in {month}", f"{share:.2f}%")


def check_quarantine_rate(pct: float) -> CheckResult:
    return CheckResult("quarantine rate", None, status(pct <= MAX_QUARANTINED_PCT),
                       f"at most {MAX_QUARANTINED_PCT}%", f"{pct:.2f}%",
                       value=pct, high=MAX_QUARANTINED_PCT)


def previous(values: dict[Month, float], month: Month) -> list[float]:
    """The values of the months directly before this one, as far as they exist.

    Later months are ignored, so checking an old month again gives the same answer.
    """
    return [values[m] for m in (month.minus(i) for i in range(1, HISTORY_MONTHS + 1)) if m in values]


def compare(check: str, values: dict[Month, float], month: Month,
            show: Callable[[float], str], smallest_margin: float = 0) -> CheckResult:
    """Fail if a month is more than 3 standard deviations from the 6 months before it.

    smallest_margin is a share of the average that is always allowed. After six very
    similar months, 3 standard deviations are so narrow that harmless changes fail.
    """
    history, found = previous(values, month), show(values[month])
    if len(history) < HISTORY_MONTHS:
        return CheckResult(check, None, NO_HISTORY, f"the {HISTORY_MONTHS} months before",
                           f"{found}, but only {len(history)} of them are loaded",
                           value=values[month])

    mean = statistics.mean(history)
    margin = max(MAX_DEVIATIONS * statistics.stdev(history), smallest_margin * mean)
    low, high = max(mean - margin, 0), mean + margin
    return CheckResult(check, None, status(abs(values[month] - mean) <= margin),
                       f"{show(low)} to {show(high)}", found, value=values[month], low=low, high=high)


def check_monthly_volume(counts: dict[Month, int], month: Month) -> CheckResult:
    return compare("monthly volume", counts, month, lambda rows: f"{rows:,.0f} rows")


def check_drift(metrics: dict[Month, Metrics], month: Month) -> list[CheckResult]:
    """Notice when the data changes its character, even though every row is valid."""
    def values(name: str) -> dict[Month, float]:
        return {m: getattr(metric, name) for m, metric in metrics.items()}

    return [
        compare("quarantine rate drift", values("quarantined_pct"), month,
                lambda pct: f"{pct:.2f}%", SMALLEST_DRIFT["quarantined_pct"]),
        compare("average fare drift", values("average_fare"), month,
                lambda dollars: f"${dollars:.2f}", SMALLEST_DRIFT["average_fare"]),
        compare("card tip rate drift", values("card_tip_pct"), month,
                lambda pct: f"{pct:.2f}%", SMALLEST_DRIFT["card_tip_pct"]),
    ]


def check_daily_volume(trips_per_day: dict[int, int], month: Month) -> CheckResult:
    """Find missing or nearly empty days.

    The monthly check allows for normal swings, so a file without its last week can
    still pass it. Those days stand out here.
    """
    days = range(1, calendar.monthrange(month.year, month.month)[1] + 1)
    trips = {day: trips_per_day.get(day, 0) for day in days}
    least = MIN_SHARE_OF_MEDIAN_DAY * statistics.median(trips.values())
    low = [day for day in days if trips[day] <= least]

    if low:
        observed = f"{len(low)} days below that: " + ", ".join(f"{month}-{day:02d}" for day in low[:5])
        observed += ", ..." if len(low) > 5 else ""
    else:
        quietest = min(days, key=trips.get)
        observed = f"quietest day is {month}-{quietest:02d} with {trips[quietest]:,} trips"
    return CheckResult("daily volume", None, status(not low), f"more than {least:,.0f} trips every day", observed)


def rows_per_month(bronze: DataFrame) -> dict[Month, int]:
    return {Month(row["year"], row["month"]): row["count"]
            for row in bronze.groupBy("year", "month").count().collect()}


def trips_per_day(bronze_month: DataFrame, month: Month) -> dict[int, int]:
    """Rows per day of the month. The few pickups dated outside the month are left out."""
    pickup = F.col("tpep_pickup_datetime")
    rows = (
        bronze_month.where(F.date_format(pickup, "yyyy-MM") == str(month))
        .groupBy(F.dayofmonth(pickup).alias("day")).count().collect()
    )
    return {row["day"]: row["count"] for row in rows}


def monthly_metrics(spark: SparkSession, month: Month, silver_table: Path,
                    quarantine_table: Path) -> dict[Month, Metrics]:
    """Metrics of this month and the months it is compared with."""
    first = month.minus(HISTORY_MONTHS)
    # Only uses the partition columns, so Delta skips all other months.
    needed = f"year * 12 + month BETWEEN {first.year * 12 + first.month} AND {month.year * 12 + month.month}"

    def read(table: Path) -> DataFrame:
        return spark.read.format("delta").load(str(table)).where(needed)

    quarantined = rows_per_month(read(quarantine_table))
    is_card = F.col("tip_pct").isNotNull()  # cash tips are not recorded
    silver = read(silver_table).groupBy("year", "month").agg(
        F.count("*").alias("trips"),
        F.avg("fare_amount").alias("fare"),
        (100 * F.sum(F.when(is_card, F.col("tip_amount"))) / F.sum(F.when(is_card, F.col("fare_amount"))))
        .alias("tip_pct"),
    )
    metrics = {}
    for row in silver.collect():
        m = Month(row["year"], row["month"])
        bad = quarantined.get(m, 0)
        metrics[m] = Metrics(100 * bad / (bad + row["trips"]), float(row["fare"]), float(row["tip_pct"] or 0))
    return metrics


def observe_bronze(spark: SparkSession, month: Month, bronze_table: Path = BRONZE_TRIPS,
                   now: datetime | None = None, live: bool = LIVE_DATA) -> list[CheckResult]:
    now = now or datetime.now(timezone.utc)
    counts = rows_per_month(spark.read.format("delta").load(str(bronze_table)))
    if month not in counts:
        raise ValueError(f"{month} is not in bronze. Run: python src/ingest_bronze.py --month {month}")

    bronze = read_month(spark, bronze_table, month)
    # As a number of seconds, so that no time zone can shift it on the way to Python.
    loaded = bronze.agg(F.max(F.unix_timestamp("_ingested_at"))).first()[0]
    per_day = trips_per_day(bronze, month)
    results = [
        check_load_freshness(datetime.fromtimestamp(loaded, timezone.utc), now),
        check_right_month(sum(per_day.values()), counts[month], month),
        check_monthly_volume(counts, month),
        check_daily_volume(per_day, month),
    ]
    if live:
        results.append(check_newest_month(max(counts), now))
    return results


def observe_silver(spark: SparkSession, month: Month, silver_table: Path = SILVER_TRIPS,
                   quarantine_table: Path = QUARANTINE_TRIPS) -> list[CheckResult]:
    metrics = monthly_metrics(spark, month, silver_table, quarantine_table)
    if month not in metrics:
        return [CheckResult("quarantine rate", None, FAILED, f"at most {MAX_QUARANTINED_PCT}%",
                            "no trips in silver")]
    return [check_quarantine_rate(metrics[month].quarantined_pct), *check_drift(metrics, month)]
