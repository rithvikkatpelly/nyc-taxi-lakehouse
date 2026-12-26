from datetime import datetime

import pytest
from pyspark.sql import functions as F

from config import Month
from ingest_bronze import BRONZE_SCHEMA, conform, ingest_month

JAN, FEB = Month(2024, 1), Month(2024, 2)


def trips(spark, count, **overrides):
    """A valid monthly file with count rows. Overrides are SQL expressions."""
    values = {name: f"CAST(1 AS {kind})" for name, kind in BRONZE_SCHEMA.items()
              if kind not in ("TIMESTAMP_NTZ", "STRING")}
    values |= {
        "tpep_pickup_datetime": "TIMESTAMP_NTZ '2024-01-15 08:30:00'",
        "tpep_dropoff_datetime": "TIMESTAMP_NTZ '2024-01-15 08:45:00'",
        "store_and_fwd_flag": "'N'",
        **overrides,
    }
    return spark.range(count).select([F.expr(sql).alias(name) for name, sql in values.items()])


@pytest.fixture
def lake(spark, tmp_path):
    """Helpers that write a source file, ingest it and read the table back."""
    class Lake:
        table = tmp_path / "bronze"

        def load(self, month, frame):
            frame.write.mode("overwrite").parquet(str(tmp_path / month.file_name))
            return ingest_month(spark, month, tmp_path, self.table)

        def rows(self):
            return spark.read.format("delta").load(str(self.table))

        def counts(self):
            return {r["_batch_month"]: r["count"]
                    for r in self.rows().groupBy("_batch_month").count().collect()}

    return Lake()


# Schema drift

def test_columns_are_matched_by_name_and_cast(spark):
    drifted = (
        trips(spark, 1, passenger_count="2.0D")
        .withColumnRenamed("airport_fee", "Airport_fee")
        .drop("cbd_congestion_fee")
    )
    result = conform(drifted.select(sorted(drifted.columns)))

    assert result.columns == list(BRONZE_SCHEMA)
    assert [kind.upper() for _, kind in result.dtypes] == list(BRONZE_SCHEMA.values())
    row = result.first()
    assert (row["passenger_count"], row["airport_fee"], row["cbd_congestion_fee"]) == (2, 1.0, None)


def test_unknown_column_stops_the_load(spark):
    with pytest.raises(ValueError, match="new_fee"):
        conform(trips(spark, 1).withColumn("new_fee", F.lit(1)))


def test_missing_required_column_stops_the_load(spark):
    with pytest.raises(ValueError, match="fare_amount"):
        conform(trips(spark, 1).drop("fare_amount"))


def test_pickup_time_is_not_shifted(lake, spark):
    lake.load(JAN, trips(spark, 1))
    assert lake.rows().first()["tpep_pickup_datetime"] == datetime(2024, 1, 15, 8, 30)


# Idempotency

def test_loading_a_month_twice_does_not_duplicate(lake, spark):
    lake.load(JAN, trips(spark, 5))
    lake.load(FEB, trips(spark, 3))
    lake.load(JAN, trips(spark, 5))
    assert lake.counts() == {"2024-01": 5, "2024-02": 3}


def test_reload_replaces_the_month_when_the_source_changed(lake, spark):
    lake.load(JAN, trips(spark, 5, fare_amount="10.0D"))
    lake.load(JAN, trips(spark, 2, fare_amount="20.0D"))
    assert [r["fare_amount"] for r in lake.rows().collect()] == [20.0, 20.0]


def test_trip_with_a_wrong_date_stays_with_its_file(lake, spark):
    stray = trips(spark, 1, tpep_pickup_datetime="TIMESTAMP_NTZ '2002-12-31 23:00:00'")
    for _ in range(2):
        lake.load(JAN, trips(spark, 4).unionByName(stray))
    assert lake.counts() == {"2024-01": 5}


def test_empty_file_does_not_erase_a_loaded_month(lake, spark):
    lake.load(JAN, trips(spark, 5))
    with pytest.raises(ValueError, match="no rows"):
        lake.load(JAN, trips(spark, 0))
    assert lake.counts() == {"2024-01": 5}


def test_previous_version_can_still_be_read(lake, spark):
    lake.load(JAN, trips(spark, 5))
    lake.load(JAN, trips(spark, 2))
    first = spark.read.format("delta").option("versionAsOf", 0).load(str(lake.table))
    assert first.count() == 5
