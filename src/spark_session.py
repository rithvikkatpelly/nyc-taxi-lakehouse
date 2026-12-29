"""The one place where Spark is configured."""
from __future__ import annotations

import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark(app_name: str = "nyc-taxi-lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Keeps _ingested_at the same wherever the job runs.
        .config("spark.sql.session.timeZone", "UTC")
        # The default of 200 would split one month (about 3M rows) into tiny files.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if "SPARK_IVY_DIR" in os.environ:  # where the Airflow image keeps the Delta jars
        builder = builder.config("spark.jars.ivy", os.environ["SPARK_IVY_DIR"])
    # Adds the Delta jar that matches the installed delta-spark and pyspark versions.
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


if __name__ == "__main__":
    session = get_spark()
    session.range(1).count()
    print(f"Spark {session.version} is ready")
    session.stop()
