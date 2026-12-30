"""Checks that a data contract cannot express, because they need history or a clock.

    python src/observability.py --month 2024-07

    load freshness   was this month loaded recently?
    newest month     has the newest month arrived? (only with LIVE_DATA=true)
    monthly volume   is the row count in line with the 6 months before?
    daily volume     does every day of the month have a plausible number of trips?

Results are saved to dq_results under the layer "trends", before a failure ends the
script with an error.
"""
from __future__ import annotations

import argparse
import calendar
import os
import statistics
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import BRONZE_TRIPS, Month
from dq_results import FAILED, NO_HISTORY, PASSED, CheckResult, save_results
from lake import read_month
from spark_session import get_spark

LAYER = "trends"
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


def status(passed: bool) -> str:
    return PASSED if passed else FAILED


def check_load_freshness(loaded_at: datetime, now: datetime,
                         max_age_days: int = MAX_LOAD_AGE_DAYS) -> CheckResult:
    age = now - loaded_at
    return CheckResult("load freshness", None, status(age <= timedelta(days=max_age_days)),
                       f"loaded in the last {max_age_days} days",
                       f"loaded {age.days} days ago, on {loaded_at:%Y-%m-%d}")


def check_newest_month(newest: Month, now: datetime) -> CheckResult:
    due = Month(now.year, now.month).minus(PUBLICATION_DELAY_MONTHS)
    return CheckResult("newest month", None, status(newest >= due), f"{due} or later", str(newest))


def check_monthly_volume(counts: dict[Month, int], month: Month) -> CheckResult:
    """Compare a month's rows with the months directly before it.

    Later months are ignored, so checking an old month again gives the same answer.
    """
    history = [counts[m] for m in (month.minus(i) for i in range(1, HISTORY_MONTHS + 1)) if m in counts]
    found = f"{counts[month]:,} rows"
    if len(history) < HISTORY_MONTHS:
        return CheckResult("monthly volume", None, NO_HISTORY, f"the {HISTORY_MONTHS} months before",
                           f"{found}, but only {len(history)} earlier months to compare with")

    mean, margin = statistics.mean(history), MAX_DEVIATIONS * statistics.stdev(history)
    return CheckResult("monthly volume", None, status(abs(counts[month] - mean) <= margin),
                       f"{mean - margin:,.0f} to {mean + margin:,.0f} rows", found)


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


def observe(spark: SparkSession, month: Month, bronze_table: Path = BRONZE_TRIPS,
            now: datetime | None = None, live: bool = LIVE_DATA) -> list[CheckResult]:
    now = now or datetime.now(timezone.utc)
    counts = rows_per_month(spark.read.format("delta").load(str(bronze_table)))
    if month not in counts:
        raise ValueError(f"{month} is not in bronze. Run: python src/ingest_bronze.py --month {month}")

    bronze = read_month(spark, bronze_table, month)
    # As a number of seconds, so that no time zone can shift it on the way to Python.
    loaded = bronze.agg(F.max(F.unix_timestamp("_ingested_at"))).first()[0]
    results = [
        check_load_freshness(datetime.fromtimestamp(loaded, timezone.utc), now),
        check_monthly_volume(counts, month),
        check_daily_volume(trips_per_day(bronze, month), month),
    ]
    if live:
        results.append(check_newest_month(max(counts), now))
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Check freshness and volume.")
    parser.add_argument("--month", nargs="+", type=Month.parse, required=True, metavar="YYYY-MM")
    args = parser.parse_args()

    spark = get_spark("observability")
    failed = False
    for month in args.month:
        results = observe(spark, month)
        save_results(spark, results, LAYER, month)
        print(month)
        for result in results:
            failed = failed or result.status == FAILED
            print(f"  {result.status:18} {result}")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
