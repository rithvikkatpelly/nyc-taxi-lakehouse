from pyspark.sql import functions as F

from compare_versions import compare
from config import Month
from helpers import bronze_trips
from lake import replace_month

JAN = Month(2024, 1)


def test_rerun_is_identical_and_a_real_change_is_seen(spark, tmp_path):
    table = tmp_path / "rebuild"

    def write(loaded_at, **overrides):
        rows = bronze_trips(spark, 3, **overrides).withColumn("_ingested_at", F.lit(loaded_at))
        replace_month(rows, table, JAN)

    write("first")
    write("second")
    assert compare(spark, table, JAN) == (1, 3, True)
    write("third", fare_amount="2.0D")
    assert compare(spark, table, JAN) == (2, 3, False)
