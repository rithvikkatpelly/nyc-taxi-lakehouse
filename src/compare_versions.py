"""Use Delta time travel to show whether the latest write changed a month's data.

    python src/compare_versions.py --month 2024-06

Every write to a Delta table creates a version, and older versions stay readable.
After a month is run again, this compares it in the newest version of each table
with the version before. Load times are ignored, since those are meant to change.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import BRONZE_TRIPS, GOLD, QUARANTINE_TRIPS, SILVER_TRIPS, Month
from spark_session import get_spark

TABLES = {
    "bronze": BRONZE_TRIPS,
    "silver": SILVER_TRIPS,
    "quarantine": QUARANTINE_TRIPS,
    "gold daily_zone_stats": GOLD / "daily_zone_stats",
    "gold hourly_demand": GOLD / "hourly_demand",
    "gold airport_trips": GOLD / "airport_trips",
}


def fingerprint(rows: DataFrame) -> tuple[int, int]:
    """Row count, and a sum of row hashes that does not depend on row order."""
    content = F.xxhash64(*[c for c in rows.columns if c != "_ingested_at"]).cast("decimal(38,0)")
    count, total = rows.agg(F.count("*"), F.sum(content)).first()
    return count, int(total or 0)


def compare(spark: SparkSession, table: Path, month: Month) -> tuple[int, int, bool]:
    """Return (latest version, rows in the month, whether the data is unchanged)."""
    latest = DeltaTable.forPath(spark, str(table)).history(1).first()["version"]
    if latest == 0:
        raise ValueError(f"{table} has only one version, so there is nothing to compare")

    def at(version: int) -> tuple[int, int]:
        rows = spark.read.format("delta").option("versionAsOf", version).load(str(table))
        return fingerprint(rows.where(month.partition_filter))

    now = at(latest)
    return latest, now[0], now == at(latest - 1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare a month with the previous table version.")
    parser.add_argument("--month", type=Month.parse, required=True, metavar="YYYY-MM")
    month = parser.parse_args().month

    spark = get_spark("compare-versions")
    changed = False
    for name, table in TABLES.items():
        version, rows, same = compare(spark, table, month)
        changed = changed or not same
        print(f"{name:22} version {version - 1} -> {version}: {rows:>9,} rows in {month}, "
              f"{'identical' if same else 'CHANGED'}")
    spark.stop()
    sys.exit(1 if changed else 0)


if __name__ == "__main__":
    main()
