#!/usr/bin/env python3
"""
Download November 2025 Yellow tripdata, read with Spark, repartition to 4,
write to parquet, and compute average size of created .parquet files (MB).
"""
from pathlib import Path
import os
import sys
import urllib.request


SOURCE_URL = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_2025-11.parquet"
)


def download_file(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        print(f"{dest} already exists — skipping download")
        return
    print(f"Downloading {url} -> {dest}")
    urllib.request.urlretrieve(url, dest)
    print("Download finished")


def compute_average_parquet_size_mb(out_dir: Path) -> float:
    sizes = []
    if not out_dir.exists():
        return 0.0
    for root, _, files in os.walk(out_dir):
        for f in files:
            if f.endswith(".parquet"):
                p = Path(root) / f
                try:
                    sizes.append(p.stat().st_size)
                except OSError:
                    pass
    if not sizes:
        return 0.0
    return sum(sizes) / len(sizes) / 1e6


def main() -> None:
    raw_path = Path("data/raw/yellow_tripdata_2025-11.parquet")
    out_dir = Path("data/yellow_nov_2025")

    download_file(SOURCE_URL, raw_path)

    try:
        from pyspark.sql import SparkSession
    except Exception as e:
        print("pyspark is required to run this script:\n", e, file=sys.stderr)
        sys.exit(2)

    spark = (
        SparkSession.builder.master("local[*]")
        .appName("yellow-nov-2025")
        .getOrCreate()
    )

    print("Reading", raw_path)
    df = spark.read.parquet(str(raw_path))

    print("Repartitioning to 4 partitions")
    df = df.repartition(4)

    print("Writing parquet to", out_dir)
    df.write.mode("overwrite").parquet(str(out_dir))

    avg_mb = compute_average_parquet_size_mb(out_dir)
    if avg_mb <= 0.0:
        print("No .parquet files found in output directory")
    else:
        print(f"Average .parquet file size: {avg_mb:.2f} MB")
    
    print("Spark UI: http://localhost:4040 — press Enter to stop")
    input()
    spark.stop()

if __name__ == "__main__":
    main()
