#!/usr/bin/env python3
"""Compute the longest trip duration in hours from the November 2025 Yellow parquet.

Run with Java 17 active and pyspark available, e.g.:
  export JAVA_HOME="$(/usr/libexec/java_home -v17)" && uv run python longest_trip.py
"""
from pathlib import Path
import sys


def main() -> int:
    p = Path('data/raw/yellow_tripdata_2025-11.parquet')
    if not p.exists():
        print('Parquet file not found:', p)
        return 2

    try:
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import to_timestamp, col, max as spark_max
    except Exception as e:
        print('pyspark is required to run this script:\n', e, file=sys.stderr)
        return 3

    spark = SparkSession.builder.master('local[*]').appName('longest-trip').getOrCreate()
    df = spark.read.parquet(str(p))
    print('Columns:', df.columns)

    pickup = 'tpep_pickup_datetime'
    dropoff = 'tpep_dropoff_datetime'

    print('Using columns:', pickup, dropoff)

    df2 = df.withColumn('pu_ts', to_timestamp(col(pickup))).withColumn('do_ts', to_timestamp(col(dropoff)))
    # Only keep rows with valid timestamps and positive duration
    from pyspark.sql.functions import (col as Fcol)
    df3 = df2.filter(Fcol('pu_ts').isNotNull() & Fcol('do_ts').isNotNull())
    duration_hours = (Fcol('do_ts').cast('long') - Fcol('pu_ts').cast('long')) / 3600.0

    max_val = df3.select(spark_max(duration_hours).alias('max_hours')).collect()[0]['max_hours']
    print('MAX_HOURS', float(max_val) if max_val is not None else None)

    spark.stop()
    return 0


if __name__ == '__main__':
    sys.exit(main())
