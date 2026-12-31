from dataclasses import replace
from functools import reduce

import pytest
from pyspark.sql import functions as F

from break_on_purpose import CASES, run_case
from config import FAILED, Month
from contract import load_contract
from helpers import bronze_trips, zones
from lake import read_month, replace_month
from transform_silver import transform_month

JULY = Month(2023, 7)


@pytest.fixture(scope="module")
def tables(spark, tmp_path_factory):
    """Seven good months with 60 trips a day, so that every kind of check can run."""
    folder = tmp_path_factory.mktemp("lake")
    paths = {name: folder / name for name in ("bronze", "silver", "quarantine")}
    for number in range(1, 8):
        month = Month(2023, number)
        rows = (
            bronze_trips(spark, 28 * 60, str(month), PULocationID="132", DOLocationID="161",
                         trip_distance="3.0D", fare_amount="10.0D + id % 7", tip_amount="2.0D",
                         tpep_pickup_datetime=f"TIMESTAMP_NTZ '{month}-01 00:00:00' "
                                              "+ make_interval(0, 0, 0, CAST(id / 60 AS INT), 8, id % 60)",
                         tpep_dropoff_datetime=f"TIMESTAMP_NTZ '{month}-01 00:00:00' "
                                               "+ make_interval(0, 0, 0, CAST(id / 60 AS INT), 9, id % 60)")
            .withColumn("_ingested_at", F.current_timestamp())
        )
        # Fill the days after the 28th, so that every month is complete.
        last = rows.where(F.dayofmonth("tpep_pickup_datetime") == 28)
        extra = [last.withColumn("tpep_pickup_datetime", F.expr(f"tpep_pickup_datetime + INTERVAL {d} DAYS"))
                 .withColumn("tpep_dropoff_datetime", F.expr(f"tpep_dropoff_datetime + INTERVAL {d} DAYS"))
                 for d in (1, 2, 3)]
        full = reduce(lambda a, b: a.unionByName(b), [rows, *extra])
        full = full.where(F.date_format("tpep_pickup_datetime", "yyyy-MM") == str(month))
        replace_month(full.coalesce(1), paths["bronze"], month)
        transform_month(spark, month, zones(spark), *paths.values())
    return paths


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.name)
def test_on_a_delta_table_problem_is_caught(spark, tables, tmp_path, case):
    contract = replace(load_contract(case.layer), min_rows=100)
    before = read_month(spark, tables[case.layer], JULY).count()
    results = run_case(spark, case, JULY, contract, tables, tmp_path)
    assert {r.check for r in results if r.status == FAILED} == case.caught_by
    assert read_month(spark, tables[case.layer], JULY).count() == before
