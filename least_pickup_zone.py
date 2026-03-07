#!/usr/bin/env python3
"""Find the least frequent pickup location Zone using the November 2025 Yellow data.

Download taxi_zone_lookup.csv to data/raw/ if missing, read lookup + trips with Spark,
join on pickup location ID and print the least frequent Zone name and count as:
  LEAST_ZONE <ZoneName> <count>

Run with Java 17 active, e.g.:
  export JAVA_HOME="$(/usr/libexec/java_home -v17)" && uv run python least_pickup_zone.py
"""
from pathlib import Path
import sys
import urllib.request
import os


LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
LOOKUP_PATH = Path("data/raw/taxi_zone_lookup.csv")
PARQUET_PATH = Path("data/raw/yellow_tripdata_2025-11.parquet")


def download_lookup():
    LOOKUP_PATH.parent.mkdir(parents=True, exist_ok=True)
    if LOOKUP_PATH.exists():
        return
    print(f"Downloading {LOOKUP_URL} -> {LOOKUP_PATH}")
    urllib.request.urlretrieve(LOOKUP_URL, str(LOOKUP_PATH))
    

def main():
    if not PARQUET_PATH.exists():
        print("Parquet file not found:", PARQUET_PATH)
        return 2

    try:
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import col
    except Exception as e:
        print("pyspark is required to run this script:\n", e, file=sys.stderr)
        return 3

    download_lookup()

    spark = SparkSession.builder.master("local[*]").appName("least-pickup-zone").getOrCreate()

    lookup = (
        spark.read.option("header", "true").csv(str(LOOKUP_PATH))
        .select(col("LocationID").cast("int").alias("LocationID"), col("Zone"))
    )

    trips = spark.read.parquet(str(PARQUET_PATH))

    pickup_col = 'PULocationID'

    trips = trips.withColumn("pickup_id", col(pickup_col).cast("int"))

    joined = trips.join(lookup, trips.pickup_id == lookup.LocationID, how="inner")

    counts = joined.groupBy("Zone").count().orderBy("count", ascending=True)

    res = counts.limit(1).collect()
    if not res:
        print("NO_RESULTS")
        spark.stop()
        return 5

    zone_name = res[0]["Zone"]
    cnt = res[0]["count"]
    print(f"LEAST_ZONE {zone_name} {cnt}")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
