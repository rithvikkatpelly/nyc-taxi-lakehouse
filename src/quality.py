"""Quality gate: run every check on one layer and stop the pipeline if one fails.

    python src/quality.py --layer bronze --month 2024-01
    python src/quality.py --layer silver --month 2024-01

Two kinds of checks run together:

    validate.py        the data contract: columns, types, empty values, ranges, duplicates
    observability.py   freshness, volume and drift, compared with earlier months

All results are saved to dq_results first. Only then does a failed check end the script
with an error, so failures are always on record.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from config import BRONZE_TRIPS, QUARANTINE_TRIPS, SILVER_TRIPS, Month
from contract import Contract, load_contract
from dq_results import FAILED, PASSED, CheckResult, save_results
from lake import read_month
from observability import observe_bronze, observe_silver
from spark_session import get_spark
from validate import validate


def check(spark: SparkSession, layer: str, month: Month, contract: Contract,
          bronze: Path = BRONZE_TRIPS, silver: Path = SILVER_TRIPS,
          quarantine: Path = QUARANTINE_TRIPS) -> list[CheckResult]:
    if layer == "bronze":
        return validate(read_month(spark, bronze, month), contract) + observe_bronze(spark, month, bronze)
    return (validate(read_month(spark, silver, month), contract)
            + observe_silver(spark, month, silver, quarantine))


def summary(results: list[CheckResult]) -> str:
    counts = {status: sum(r.status == status for r in results) for status in {r.status for r in results}}
    parts = [f"{counts.pop(PASSED, 0)} of {len(results)} checks passed"]
    return ", ".join(parts + [f"{count} {status}" for status, count in sorted(counts.items())])


def main() -> None:
    parser = argparse.ArgumentParser(description="Check one layer of the lakehouse.")
    parser.add_argument("--layer", choices=("bronze", "silver"), required=True)
    parser.add_argument("--month", nargs="+", type=Month.parse, required=True, metavar="YYYY-MM")
    parser.add_argument("--verbose", action="store_true", help="show every check, not only the failed ones")
    args = parser.parse_args()

    spark = get_spark(f"quality-{args.layer}")
    contract = load_contract(args.layer)
    failed = False
    for month in args.month:
        results = check(spark, args.layer, month, contract)
        save_results(spark, results, args.layer, month)
        failed = failed or any(result.status == FAILED for result in results)
        print(f"{month} {args.layer}: {summary(results)}")
        for result in results:
            if args.verbose or result.status == FAILED:
                print(f"  {result.status:18} {result}")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
