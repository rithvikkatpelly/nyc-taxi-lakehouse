from pyspark.sql import functions as F

from profile_bronze import profile, repeated_keys
from test_ingest_bronze import trips


def test_profile_counts_each_problem(spark):
    good = trips(spark, 2)
    no_passengers = trips(spark, 1, passenger_count="CAST(NULL AS BIGINT)")
    refund = trips(spark, 1, fare_amount="-5.0D")
    bronze = good.unionByName(no_passengers).unionByName(refund).withColumn("_batch_month", F.lit("2024-01"))

    row = profile(bronze).first()
    assert row["rows"] == 4
    assert (row["no passenger count"], row["negative fare"], row["0 passengers"]) == (25.0, 25.0, 0.0)
    assert repeated_keys(bronze).first()["repeated"] == 2
