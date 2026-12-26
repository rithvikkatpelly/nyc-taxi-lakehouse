"""Load monthly trip files into the bronze Delta table.

    python src/ingest_bronze.py --month 2024-01 2024-02 2024-03

Bronze keeps every row, including bad ones; cleaning happens in silver. Loading a
month replaces that month and nothing else, so any month can be loaded again.
"""
from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import BRONZE_TRIPS, LANDING, Month
from spark_session import get_spark

# The one schema every monthly file is cast to. TLC has changed the files over time.
# For example, 2023-01 stores passenger_count as a decimal and names a column
# airport_fee; the 2024 files store a whole number and name it Airport_fee.
#
# Pickup and dropoff are New York wall-clock times without a time zone, so they
# stay TIMESTAMP_NTZ (no time zone) and are never shifted.
BRONZE_SCHEMA = {
    "VendorID": "INT",
    "tpep_pickup_datetime": "TIMESTAMP_NTZ",
    "tpep_dropoff_datetime": "TIMESTAMP_NTZ",
    "passenger_count": "BIGINT",
    "trip_distance": "DOUBLE",
    "RatecodeID": "BIGINT",
    "store_and_fwd_flag": "STRING",
    "PULocationID": "INT",
    "DOLocationID": "INT",
    "payment_type": "BIGINT",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "congestion_surcharge": "DOUBLE",
    "airport_fee": "DOUBLE",
    "cbd_congestion_fee": "DOUBLE",
}
# Columns that some months do not have. They are filled with NULL.
OPTIONAL = {"congestion_surcharge", "airport_fee", "cbd_congestion_fee"}


def conform(raw: DataFrame) -> DataFrame:
    """Give a monthly file the bronze column names, order and types.

    An unknown or missing column stops the load. Dropping it quietly would lose
    data that nobody notices until much later.
    """
    actual = {name.lower(): name for name in raw.columns}
    expected = {name.lower() for name in BRONZE_SCHEMA}

    unknown = sorted(actual[name] for name in actual.keys() - expected)
    if unknown:
        raise ValueError(f"new columns {unknown}: add them to BRONZE_SCHEMA")
    missing = sorted(name for name in BRONZE_SCHEMA
                     if name.lower() not in actual and name not in OPTIONAL)
    if missing:
        raise ValueError(f"required columns are missing: {missing}")

    return raw.select([
        (F.col(actual[name.lower()]) if name.lower() in actual else F.lit(None))
        .cast(data_type).alias(name)
        for name, data_type in BRONZE_SCHEMA.items()
    ])


def ingest_month(spark: SparkSession, month: Month, landing: Path = LANDING,
                 table: Path = BRONZE_TRIPS) -> int:
    """Replace one month of the bronze table with its source file; return the row count."""
    source = landing / month.file_name
    if not source.exists():
        raise FileNotFoundError(f"{source} not found. Run: python src/download.py --month {month}")

    raw = spark.read.parquet(str(source))
    source_rows = raw.count()
    if source_rows == 0:
        # Without this check, an empty file would replace a good month with nothing.
        raise ValueError(f"{source.name} has no rows")

    batch = (
        conform(raw)
        .withColumn("_source_file", F.lit(source.name))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_month", F.lit(str(month)))
        # The partition comes from the file, not the pickup time: files contain a few
        # trips with wrong dates, and those must be replaced along with their file.
        .withColumn("year", F.lit(month.year))
        .withColumn("month", F.lit(month.month))
    )
    (
        batch.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", month.partition_filter)
        .partitionBy("year", "month")
        .save(str(table))
    )

    stored = spark.read.format("delta").load(str(table)).where(month.partition_filter).count()
    if stored != source_rows:
        raise RuntimeError(f"{month}: source has {source_rows} rows but bronze has {stored}")
    return stored


def main() -> None:
    parser = argparse.ArgumentParser(description="Load TLC files into bronze.")
    parser.add_argument("--month", nargs="+", type=Month.parse, required=True, metavar="YYYY-MM")
    args = parser.parse_args()

    spark = get_spark("ingest-bronze")
    for month in args.month:
        rows = ingest_month(spark, month)
        print(f"{month}: {rows:,} rows in bronze, matches the source file")
    spark.stop()


if __name__ == "__main__":
    main()
