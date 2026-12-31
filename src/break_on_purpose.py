"""Break copies of real data and check that every problem is caught.

    python src/break_on_purpose.py --month 2024-07

Each case damages one loaded month in one way, runs the same checks as the pipeline,
and compares the checks that fail with the ones that should. Writes the outcome to
results/failure_tests.md.

The real tables are only read. Damaged copies go to a temporary folder. Cases that
need earlier months use a shallow clone: a Delta table that shares the original's
files, so 20 million rows of history are not copied.
"""
from __future__ import annotations

import argparse
import shutil
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import BRONZE_TRIPS, FAILED, LAKE, NO_HISTORY, QUARANTINE_TRIPS, ROOT, SILVER_TRIPS, Month
from contract import Contract, load_contract
from dq_results import CheckResult
from lake import read_month, replace_month
from quality import check
from spark_session import get_spark

WORKSPACE = LAKE / "failure_tests"
REPORT = ROOT / "results" / "failure_tests.md"
PICKUP = "tpep_pickup_datetime"


@dataclass(frozen=True)
class Case:
    name: str
    layer: str
    damage: Callable[[DataFrame], DataFrame]
    caught_by: set[str]
    needs_history: bool = False


def money(sql: str):
    return F.expr(f"CAST({sql} AS DECIMAL(10,2))")


CASES = [
    Case("The file ends after the 19th", "bronze",
         lambda rows: rows.where(F.dayofmonth(PICKUP) < 20), {"daily volume"}),
    Case("The file holds another month", "bronze",
         lambda rows: rows.withColumn(PICKUP, F.expr(f"{PICKUP} + INTERVAL 40 DAYS")),
         {"right month", "daily volume"}),
    Case("Half of all rows are missing", "bronze",
         lambda rows: rows.sample(0.5, seed=1), {"monthly volume"}, needs_history=True),
    Case("The month was last loaded 60 days ago", "bronze",
         lambda rows: rows.withColumn("_ingested_at", F.expr("current_timestamp() - INTERVAL 60 DAYS")),
         {"load freshness"}),
    Case("1,000 trips appear twice", "silver",
         lambda rows: rows.unionByName(rows.limit(1000)), {"unique"}),
    Case("A column changes its type", "silver",
         lambda rows: rows.withColumn("fare_amount", F.col("fare_amount").cast("double")), {"schema"}),
    Case("1% of distances are negative", "silver",
         lambda rows: rows.withColumn("trip_distance", F.expr(
             "IF(rand(1) < 0.01, -trip_distance, trip_distance)")), {"range"}),
    Case("1% of trips have no pickup borough", "silver",
         lambda rows: rows.withColumn("pickup_borough", F.expr(
             "IF(rand(1) < 0.01, NULL, pickup_borough)")), {"not empty"}),
    # Every row of the last two is valid on its own. Only the averages give them away.
    Case("Fares and tips are 30% too high", "silver",
         lambda rows: rows.withColumn("fare_amount", money("least(fare_amount * 1.3, 1000)"))
         .withColumn("tip_amount", money("tip_amount * 1.3")), {"average fare drift"}, needs_history=True),
    Case("Half of all tips are not recorded", "silver",
         lambda rows: rows.withColumn("tip_amount", money("IF(rand(1) < 0.5, 0, tip_amount)")),
         {"card tip rate drift"}, needs_history=True),
]


def run_case(spark: SparkSession, case: Case, month: Month, contract: Contract, tables: dict[str, Path],
             workspace: Path = WORKSPACE) -> list[CheckResult]:
    original, copy = tables[case.layer], workspace / case.layer
    shutil.rmtree(copy, ignore_errors=True)
    if case.needs_history:
        spark.sql(f"CREATE TABLE delta.`{copy}` SHALLOW CLONE delta.`{original}`")
    replace_month(case.damage(read_month(spark, original, month)), copy, month)
    return check(spark, case.layer, month, contract, **{**tables, case.layer: copy})


def report(rows: list[str], month: Month) -> str:
    return "\n".join([
        "# Failure tests", "",
        f"Each problem was put into a copy of {month}, and the pipeline's own checks were run on it.", "",
        "| Problem | Layer | Caught by | What the check found |", "|---|---|---|---|", *rows, ""])


def main() -> None:
    parser = argparse.ArgumentParser(description="Break copies of real data and see what is caught.")
    parser.add_argument("--month", type=Month.parse, required=True, metavar="YYYY-MM")
    month = parser.parse_args().month

    spark = get_spark("break-on-purpose")
    tables = {"bronze": BRONZE_TRIPS, "silver": SILVER_TRIPS, "quarantine": QUARANTINE_TRIPS}
    contracts = {layer: load_contract(layer) for layer in ("bronze", "silver")}
    has_history = not any(
        r.status == NO_HISTORY for r in check(spark, "bronze", month, contracts["bronze"], **tables))

    rows, missed = [], 0
    try:
        for case in CASES:
            if case.needs_history and not has_history:
                print(f"SKIPPED  {case.name}: {month} does not have 6 earlier months")
                continue
            failed = [r for r in run_case(spark, case, month, contracts[case.layer], tables)
                      if r.status == FAILED]
            caught = {r.check for r in failed}
            missed += caught != case.caught_by
            verdict = "CAUGHT " if caught == case.caught_by else "PROBLEM"
            print(f"{verdict}  {case.name}: {', '.join(sorted(caught)) or 'nothing failed'}")
            if caught != case.caught_by:
                print(f"         expected {', '.join(sorted(case.caught_by))}")
            rows.append(f"| {case.name} | {case.layer} | {', '.join(r.check for r in failed)} "
                        f"| {'; '.join(r.observed for r in failed)} |")
    finally:
        shutil.rmtree(WORKSPACE, ignore_errors=True)
        spark.stop()
    if missed:
        sys.exit(f"{missed} of {len(rows)} problems were not caught as expected")
    print(f"All {len(rows)} problems were caught.")
    if has_history:  # do not replace a full report with a partial one
        REPORT.parent.mkdir(exist_ok=True)
        REPORT.write_text(report(rows, month))
        print(f"Saved {REPORT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
