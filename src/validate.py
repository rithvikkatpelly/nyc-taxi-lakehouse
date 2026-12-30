"""Check one layer of the lakehouse against its data contract.

    python src/validate.py --layer bronze --month 2024-01
    python src/validate.py --layer silver --month 2024-01

The rules come from contracts/ and are run by Great Expectations. Every outcome is
saved to the dq_results table first. Only then does a failed check end the script
with an error, so failures are always on record.
"""
from __future__ import annotations

import argparse
import os
import sys

# Must be set before the import: do not send usage statistics.
os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import DataFrame

from config import BRONZE_TRIPS, SILVER_TRIPS, Month
from contract import Contract, load_contract
from dq_results import FAILED, PASSED, CheckResult, save_results
from lake import read_month
from spark_session import get_spark

TABLES = {"bronze": BRONZE_TRIPS, "silver": SILVER_TRIPS}


def check_schema(rows: DataFrame, contract: Contract) -> CheckResult:
    """Compare column names and exact types.

    Great Expectations cannot do this one: it treats decimal(10,2) and decimal(8,1)
    as the same type.
    """
    actual = dict(rows.dtypes)
    expected = {name: column.type for name, column in contract.columns.items()}
    problems = (
        [f"missing {name}" for name in expected if name not in actual]
        + [f"unknown {name}" for name in actual if name not in expected]
        + [f"{name} is {actual[name]}, not {expected[name]}"
           for name in expected if name in actual and actual[name] != expected[name]]
    )
    return CheckResult("schema", None, FAILED if problems else PASSED,
                       f"{len(expected)} columns with the agreed types",
                       "; ".join(problems) or "all columns match")


def build_suite(contract: Contract, present: set[str]) -> list[tuple[str, str | None, str, gxe.Expectation]]:
    """Turn a contract into (check, column, expected, expectation) entries.

    Rules for columns that are not present are left out. The schema check reports those.
    """
    suite = [("row count", None, f"at least {contract.min_rows:,}",
              gxe.ExpectTableRowCountToBeBetween(min_value=contract.min_rows))]
    for name, column in contract.columns.items():
        if name not in present:
            continue
        if column.required:
            suite.append(("not empty", name, "no empty values",
                          gxe.ExpectColumnValuesToNotBeNull(column=name)))
        if column.min is not None or column.max is not None:
            suite.append(("range", name, f"{column.min} to {column.max}",
                          gxe.ExpectColumnValuesToBeBetween(column=name, min_value=column.min,
                                                            max_value=column.max)))
        if column.allowed is not None:
            suite.append(("allowed values", name, ", ".join(map(str, column.allowed)),
                          gxe.ExpectColumnValuesToBeInSet(column=name, value_set=column.allowed)))
    if contract.unique and present.issuperset(contract.unique):
        suite.append(("unique", ", ".join(contract.unique), "no repeated rows",
                      gxe.ExpectCompoundColumnsToBeUnique(column_list=contract.unique)))
    return suite


def describe(outcome) -> tuple[str, int | None]:
    """Return (what was found, number of failing rows) for one Great Expectations result."""
    result = outcome.result
    if "unexpected_count" in result:
        count = result["unexpected_count"]
        if not count:
            return "no failing rows", 0
        examples = list(dict.fromkeys(str(value) for value in result.get("partial_unexpected_list", [])))[:3]
        return f"{count:,} failing rows" + (f", such as {', '.join(examples)}" if examples else ""), count
    if "observed_value" in result:
        return f"{result['observed_value']:,}", None
    return "the check could not run", None


def validate(rows: DataFrame, contract: Contract) -> list[CheckResult]:
    suite = build_suite(contract, set(rows.columns))
    context = gx.get_context(mode="ephemeral")
    context.variables.progress_bars = {"globally": False}
    batch = (
        context.data_sources.add_spark("lakehouse").add_dataframe_asset(contract.table)
        .add_batch_definition_whole_dataframe("month").get_batch({"dataframe": rows})
    )
    # One call for the whole suite lets Great Expectations combine its Spark queries.
    outcomes = batch.validate(gx.ExpectationSuite(
        name=contract.table, expectations=[expectation for *_, expectation in suite])).results

    # Results can come back in another order, so match them by rule and columns.
    def key(kind: str, options: dict) -> tuple:
        return kind, str(options.get("column") or options.get("column_list"))

    by_rule = {key(o.expectation_config.type, o.expectation_config.kwargs): o for o in outcomes}
    results = [check_schema(rows, contract)]
    for check, column, expected, expectation in suite:
        config = expectation.configuration
        outcome = by_rule[key(config.type, config.kwargs)]
        observed, failed_rows = describe(outcome)
        results.append(CheckResult(check, column, PASSED if outcome.success else FAILED,
                                   expected, observed, failed_rows))
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Check one layer against its data contract.")
    parser.add_argument("--layer", choices=sorted(TABLES), required=True)
    parser.add_argument("--month", nargs="+", type=Month.parse, required=True, metavar="YYYY-MM")
    args = parser.parse_args()

    spark = get_spark(f"validate-{args.layer}")
    contract = load_contract(args.layer)
    failed = False
    for month in args.month:
        results = validate(read_month(spark, TABLES[args.layer], month), contract)
        save_results(spark, results, args.layer, month)
        problems = [result for result in results if result.status == FAILED]
        failed = failed or bool(problems)
        print(f"{month} {args.layer}: {len(results) - len(problems)} of {len(results)} checks passed")
        for problem in problems:
            print(f"  FAILED {problem}")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
