"""Reorganize the silver files by pickup zone and measure what that changes.

    python src/optimize_silver.py

ZORDER puts trips from the same zone into the same files, so a query for one zone
can skip the others. It only helps if a month has several files. Delta aims for
1 GB per file, more than a whole month, so the target size is lowered first.

The "before" numbers come from the previous table version, read with time travel.
"""
from __future__ import annotations

import argparse
import statistics
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import SILVER_TRIPS
from spark_session import get_spark

TARGET_FILE_BYTES = 16 * 1024 * 1024
RUNS = 7
QUERIES = {
    "One zone, all months (JFK)": "pickup_zone_id = 132",
    "One quiet zone, all months (Bay Ridge)": "pickup_zone_id = 14",
    "One month, all zones": "year = 2024 AND month = 1",
}


def files_read(query: DataFrame) -> int:
    """How many data files Delta still has to open after skipping."""
    leaves = query._jdf.queryExecution().optimizedPlan().collectLeaves()
    return len(leaves.head().relation().location().inputFiles())


def measure(spark: SparkSession, table: Path, version: int, condition: str) -> tuple[int, float]:
    """Return (files read, median seconds) for a typical summary query."""
    # Opened once, outside the timer. Opening an older version is slower than opening
    # the newest one, which would make every "before" query look slow.
    trips = spark.read.format("delta").option("versionAsOf", version).load(str(table))

    def query() -> DataFrame:
        return trips.where(condition).agg(F.count("*"), F.avg("fare_amount"), F.avg("trip_minutes"))

    query().collect()  # the first run also loads the version's file list
    seconds = []
    for _ in range(RUNS):
        start = time.perf_counter()
        query().collect()
        seconds.append(time.perf_counter() - start)
    return files_read(query()), statistics.median(seconds)


def optimize(spark: SparkSession, table: Path, target_bytes: int = TARGET_FILE_BYTES) -> tuple[int, int]:
    """Rewrite the files ordered by zone; return the versions before and after."""
    def version() -> int:
        return DeltaTable.forPath(spark, str(table)).history(1).first()["version"]

    before = version()
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(target_bytes))
    DeltaTable.forPath(spark, str(table)).optimize().executeZOrderBy("pickup_zone_id")
    return before, version()


def main() -> None:
    argparse.ArgumentParser(description="ZORDER silver by pickup zone and compare query times.").parse_args()
    spark = get_spark("optimize-silver")
    before, after = optimize(spark, SILVER_TRIPS)

    for condition in QUERIES.values():  # warm up both versions, so neither has an advantage
        for version in (before, after):
            measure(spark, SILVER_TRIPS, version, condition)
    print(f"Version {before} (before) against version {after} (after), median of {RUNS} runs\n")
    print("| Query | Files before | Files after | Time before | Time after |")
    print("|---|---|---|---|---|")
    for name, condition in QUERIES.items():
        old_files, old_time = measure(spark, SILVER_TRIPS, before, condition)
        new_files, new_time = measure(spark, SILVER_TRIPS, after, condition)
        print(f"| {name} | {old_files} | {new_files} | {old_time:.2f} s | {new_time:.2f} s |")
    spark.stop()


if __name__ == "__main__":
    main()
