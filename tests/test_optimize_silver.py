from pyspark.sql import functions as F

from config import Month
from helpers import bronze_trips
from lake import replace_month
from optimize_silver import files_read, optimize


def test_zorder_keeps_rows_and_lets_zone_queries_skip_files(spark, tmp_path):
    table = tmp_path / "rebuild"
    trips = (
        bronze_trips(spark, 20_000)
        .withColumn("pickup_zone_id", (F.rand(seed=1) * 200).cast("int"))
        .withColumn("noise", F.rand(seed=2))
    )
    replace_month(trips.repartition(4), table, Month(2024, 1))

    before, after = optimize(spark, table, target_bytes=40_000)

    def zone(version):
        rows = spark.read.format("delta").option("versionAsOf", version).load(str(table))
        return rows.where("pickup_zone_id = 7")

    def share_read(version):
        everything = spark.read.format("delta").option("versionAsOf", version).load(str(table))
        return files_read(zone(version)) / files_read(everything)

    assert zone(before).count() == zone(after).count() > 0
    assert share_read(before) == 1
    assert share_read(after) < 0.7
