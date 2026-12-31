from dataclasses import astuple, replace
from functools import reduce

import pytest

from config import Month
from contract import Column, load_contract
from dq_results import FAILED, PASSED, SCHEMA, CheckResult, read_results, save_results
from helpers import bronze_trips, zones
from ingest_bronze import BRONZE_SCHEMA
from pyspark.sql import functions as F
from transform_silver import split
from validate import check_schema, validate

JAN, FEB = Month(2024, 1), Month(2024, 2)
SILVER = replace(load_contract("silver"), min_rows=3)


def with_partition(frame):
    return frame.withColumn("year", F.lit(2024)).withColumn("month", F.lit(1))


@pytest.fixture(scope="module")
def silver(spark):
    rows = reduce(lambda a, b: a.unionByName(b), [
        bronze_trips(spark, 1, fare_amount=f"{fare}.0D", PULocationID="132", DOLocationID="161")
        for fare in (10, 11, 12)
    ])
    return with_partition(split(rows, zones(spark))[0]).coalesce(1).cache()


def failures(results):
    return [(r.check, r.column, r.failed_rows) for r in results if r.status == FAILED]


# The contracts agree with the code

def test_silver_contract_matches_what_the_pipeline_writes(silver):
    assert check_schema(silver, SILVER).status == PASSED


def test_bronze_contract_matches_the_bronze_schema(spark):
    contract = load_contract("bronze")
    rows = with_partition(bronze_trips(spark)).withColumn("_ingested_at", F.current_timestamp())
    assert check_schema(rows, contract).status == PASSED
    assert set(BRONZE_SCHEMA) < set(contract.columns)


def test_misspelled_rule_is_rejected():
    with pytest.raises(TypeError):
        Column(**{"type": "int", "requird": True})


# Each kind of rule catches its problem, and nothing else is reported

def test_good_data_passes_every_check(silver):
    results = validate(silver, SILVER)
    assert failures(results) == []
    assert len(results) == 39


@pytest.mark.parametrize("change, expected", [
    ({"trip_distance": "IF(fare_amount = 10, -1, trip_distance)"}, ("range", "trip_distance", 1)),
    ({"payment_type": "9"}, ("allowed values", "payment_type", 3)),
    ({"pickup_zone_id": "IF(fare_amount = 10, 266, pickup_zone_id)"}, ("range", "pickup_zone_id", 1)),
    ({"tip_amount": "IF(fare_amount = 10, NULL, tip_amount)"}, ("not empty", "tip_amount", 1)),
])
def test_bad_values_are_caught(silver, change, expected):
    (column, sql), = change.items()
    data_type = dict(silver.dtypes)[column]
    broken = silver.withColumn(column, F.expr(f"CAST({sql} AS {data_type})"))
    assert failures(validate(broken, SILVER)) == [expected]


def test_repeated_trip_is_caught(silver):
    broken = silver.unionByName(silver.where("fare_amount = 10"))
    assert failures(validate(broken, SILVER)) == [("unique", ", ".join(SILVER.unique), 2)]


def test_too_few_rows_are_caught(silver):
    result, = [r for r in validate(silver.limit(1), SILVER) if r.status == FAILED]
    assert (result.check, result.observed) == ("row count", "1")


def test_changed_schema_is_described(silver):
    broken = (
        silver.drop("tip_pct").withColumn("surprise", F.lit(1))
        .withColumn("fare_amount", F.col("fare_amount").cast("decimal(8,1)"))
    )
    result, = [r for r in validate(broken, SILVER) if r.status == FAILED]
    assert result.check == "schema"
    assert result.observed == ("missing tip_pct; unknown surprise; "
                               "fare_amount is decimal(8,1), not decimal(10,2)")


# Saved results

def test_rerun_replaces_only_its_own_layer_and_month(spark, tmp_path):
    table = tmp_path / "rebuild"
    good = CheckResult("row count", None, PASSED, "at least 1", "5")
    bad = CheckResult("range", "fare_amount", FAILED, "0 to 1000", "2 failing rows", 2)
    save_results(spark, [good, bad], "silver", JAN, table)
    save_results(spark, [good], "bronze", JAN, table)
    save_results(spark, [good], "silver", FEB, table)
    save_results(spark, [good], "silver", JAN, table)

    rows = read_results(spark, table).select("month", "layer", "status").collect()
    assert sorted(map(tuple, rows)) == [(1, "bronze", PASSED), (1, "silver", PASSED), (2, "silver", PASSED)]


def test_whole_numbers_fit_the_results_table(spark):
    limit = CheckResult("load freshness", None, PASSED, "at most 35 days", "1 day", value=1, high=35)
    row = spark.createDataFrame([astuple(limit)], SCHEMA).first()
    assert (row["value"], row["low"], row["high"]) == (1.0, None, 35.0)
