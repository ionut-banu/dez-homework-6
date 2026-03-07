#!/usr/bin/env python3
"""Count Yellow taxi trips that started on 2025-11-15.

Usage: run via the project's environment so pyspark is available, e.g.: 
  export JAVA_HOME="$(/usr/libexec/java_home -v17)" && uv run python count_2025_11_15.py
"""
from pathlib import Path
import sys


def main():
    p = Path('data/raw/yellow_tripdata_2025-11.parquet')
    if not p.exists():
        print('Parquet file not found:', p)
        return 2

    try:
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import to_date, col
    except Exception as e:
        print('pyspark is required to run this script:\n', e, file=sys.stderr)
        return 3

    spark = SparkSession.builder.master('local[*]').appName('count-2025-11-15').getOrCreate()
    df = spark.read.parquet(str(p))

    # discover pickup column
    pickup_col = 'tpep_pickup_datetime'

    df2 = df.withColumn('pickup_date', to_date(col(pickup_col)))
    count = df2.filter(col('pickup_date') == '2025-11-15').count()
    print('COUNT_2025_11_15', count)

    spark.stop()
    return 0


if __name__ == '__main__':
    sys.exit(main())
