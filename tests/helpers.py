"""Builders for small test tables."""
from pyspark.sql import functions as F

from ingest_bronze import BRONZE_SCHEMA


def trips(spark, count=1, **overrides):
    """Valid rows in the shape of a monthly TLC file. Overrides are SQL expressions."""
    values = {name: f"CAST(1 AS {kind})" for name, kind in BRONZE_SCHEMA.items()
              if kind not in ("TIMESTAMP_NTZ", "STRING")}
    values |= {
        "tpep_pickup_datetime": "TIMESTAMP_NTZ '2024-01-15 08:30:00'",
        "tpep_dropoff_datetime": "TIMESTAMP_NTZ '2024-01-15 08:45:00'",
        "store_and_fwd_flag": "'N'",
        **overrides,
    }
    return spark.range(count).select([F.expr(sql).alias(name) for name, sql in values.items()])


def bronze_trips(spark, count=1, month="2024-01", **overrides):
    """The same, as rows of the bronze table."""
    return (
        trips(spark, count, **overrides)
        .withColumn("_source_file", F.lit("test.parquet"))
        .withColumn("_batch_month", F.lit(month))
    )


def zones(spark):
    return spark.createDataFrame(
        [("1", "EWR", "Newark Airport"), ("132", "Queens", "JFK Airport"), ("161", "Manhattan", "Midtown Center")],
        "LocationID STRING, Borough STRING, Zone STRING",
    )
