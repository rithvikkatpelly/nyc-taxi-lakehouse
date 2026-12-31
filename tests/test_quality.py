from dataclasses import replace
from functools import reduce

import pytest
from pyspark.sql import functions as F

from config import Month
from contract import load_contract
from dq_results import FAILED, NO_HISTORY, PASSED, CheckResult
from helpers import bronze_trips, zones
from lake import replace_month
from quality import check, summary
from transform_silver import transform_month

FEB = Month(2023, 2)


@pytest.fixture
def load(spark, tmp_path):
    """Load February 2023 with one trip a day, then run the checks of one layer."""
    tables = [tmp_path / name for name in ("bronze", "silver", "quarantine")]

    def run(layer, days=range(1, 29), bad_days=(), file_month=FEB):
        rows = reduce(lambda a, b: a.unionByName(b), [
            bronze_trips(spark, 1, str(file_month), PULocationID="132", DOLocationID="161",
                         tpep_pickup_datetime=f"TIMESTAMP_NTZ '2023-02-{day:02d} 10:00:00'",
                         tpep_dropoff_datetime=f"TIMESTAMP_NTZ '2023-02-{day:02d} 10:15:00'",
                         fare_amount="-5.0D" if day in bad_days else "10.0D")
            for day in days
        ]).coalesce(1).withColumn("_ingested_at", F.current_timestamp())
        replace_month(rows, tables[0], file_month)
        transform_month(spark, file_month, zones(spark), *tables)
        contract = replace(load_contract(layer), min_rows=1)
        results = check(spark, layer, file_month, contract, *tables)
        return {r.check for r in results if r.status == FAILED}

    return run


@pytest.mark.parametrize("layer", ["bronze", "silver"])
def test_good_month_on_a_delta_table_passes(load, layer):
    assert load(layer) == set()


def test_cut_off_month_on_a_delta_table_fails(load):
    assert load("bronze", days=range(1, 20)) == {"daily volume"}


def test_wrong_file_on_a_delta_table_fails_in_both_layers(load):
    march = Month(2023, 3)
    assert load("bronze", file_month=march) == {"right month", "daily volume"}
    assert load("silver", file_month=march) == {"row count", "quarantine rate"}


def test_too_many_rejected_rows_on_a_delta_table_fail(load):
    assert load("silver", bad_days=(3, 4)) == {"quarantine rate"}


def test_summary_does_not_count_missing_history_as_passed():
    results = [CheckResult("a", None, status, "", "") for status in (PASSED, PASSED, FAILED, NO_HISTORY)]
    assert summary(results) == "2 of 4 checks passed, 1 failed, 1 not enough history"
