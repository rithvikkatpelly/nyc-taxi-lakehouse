"""Quality gates: stop the pipeline when a month looks wrong.

    python src/quality.py --layer bronze --month 2024-01
    python src/quality.py --layer silver --month 2024-01

The load steps already check that no rows were lost. These checks ask a different
question: is this month believable? All problems are listed before the script fails.
"""
from __future__ import annotations

import argparse
import calendar
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import BRONZE_TRIPS, QUARANTINE_TRIPS, SILVER_TRIPS, Month
from lake import read_month
from spark_session import get_spark
from transform_silver import TRIP_KEY

# The smallest month of 2024 has 2.96 million rows, so far fewer means a partial file.
MIN_ROWS = 1_000_000
# 2024 ranges from 2.9% to 4.2%.
MAX_QUARANTINED_PCT = 5.0
# 2024 never has more than 0.002% of pickups outside the file's month.
MAX_OUTSIDE_MONTH_PCT = 1.0


def check_bronze(bronze: DataFrame, month: Month, min_rows: int = MIN_ROWS) -> list[str]:
    outside = F.date_format("tpep_pickup_datetime", "yyyy-MM") != str(month)
    row = bronze.agg(
        F.count("*").alias("rows"),
        F.count_if(F.coalesce(outside, F.lit(True))).alias("outside"),
    ).first()

    if row["rows"] < min_rows:
        return [f"only {row['rows']:,} rows, expected at least {min_rows:,}"]
    outside_pct = 100 * row["outside"] / row["rows"]
    if outside_pct > MAX_OUTSIDE_MONTH_PCT:
        return [f"{outside_pct:.1f}% of pickups are not in {month}, so this may be the wrong file"]
    return []


def check_silver(silver: DataFrame, quarantined: int, month: Month) -> list[str]:
    row = silver.agg(
        F.count("*").alias("rows"),
        F.count_if(F.expr(" OR ".join(f"{c} IS NULL" for c in TRIP_KEY))).alias("null keys"),
        F.count_if(~F.col("fare_amount").between(0, 1000)).alias("fares outside $0 to $1,000"),
        F.count_if((F.col("trip_distance") <= 0) | (F.col("trip_distance") > 200)).alias("impossible distances"),
        F.count_distinct("pickup_date").alias("days"),
    ).first()
    if row["rows"] == 0:
        return ["no rows"]

    problems = [f"{row[name]:,} rows with {name}"
                for name in ("null keys", "fares outside $0 to $1,000", "impossible distances") if row[name]]

    repeated = row["rows"] - silver.select(*TRIP_KEY).distinct().count()
    if repeated:
        problems.append(f"{repeated:,} duplicate trips")
    days = calendar.monthrange(month.year, month.month)[1]
    if row["days"] != days:
        problems.append(f"trips on {row['days']} days, but the month has {days}")
    quarantined_pct = 100 * quarantined / (row["rows"] + quarantined)
    if quarantined_pct > MAX_QUARANTINED_PCT:
        problems.append(f"{quarantined_pct:.1f}% of rows quarantined, the limit is {MAX_QUARANTINED_PCT}%")
    return problems


def check(spark: SparkSession, layer: str, month: Month, bronze: Path = BRONZE_TRIPS,
          silver: Path = SILVER_TRIPS, quarantine: Path = QUARANTINE_TRIPS) -> list[str]:
    if layer == "bronze":
        return check_bronze(read_month(spark, bronze, month), month)
    return check_silver(read_month(spark, silver, month), read_month(spark, quarantine, month).count(), month)


def main() -> None:
    parser = argparse.ArgumentParser(description="Check one layer of the lakehouse.")
    parser.add_argument("--layer", choices=("bronze", "silver"), required=True)
    parser.add_argument("--month", nargs="+", type=Month.parse, required=True, metavar="YYYY-MM")
    args = parser.parse_args()

    spark = get_spark(f"quality-{args.layer}")
    failed = False
    for month in args.month:
        problems = check(spark, args.layer, month)
        failed = failed or bool(problems)
        print(f"{month} {args.layer}: {'FAILED' if problems else 'passed'}")
        for problem in problems:
            print(f"  - {problem}")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
