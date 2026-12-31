"""Run a data contract with Great Expectations. Used by quality.py.

The rules themselves are in contracts/.
"""
from __future__ import annotations

import os

# Must be set before the import: do not send usage statistics.
os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import DataFrame

from contract import Contract
from dq_results import FAILED, PASSED, CheckResult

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
        # Missing values say nothing, and whole rows are too long for a Slack message.
        examples = list(dict.fromkeys(str(value) for value in result.get("partial_unexpected_list", [])
                                      if value is not None and not isinstance(value, dict)))[:3]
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

