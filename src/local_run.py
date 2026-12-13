"""Run the Glue job transformation locally in plain PySpark.

Uses the shared transform from src/transforms.py — the same code the
Glue job runs — minus the Glue runtime: reads the sample CSV, writes
the same partitioned Parquet layout to a local folder so the output
can be inspected (and loaded by Athena against S3 when deployed).

Usage:
  python src/generate_sample_data.py --out data/raw
  spark-submit src/local_run.py --raw data/raw/sales.csv --out data/curated
"""
import argparse
import os
import sys
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from transforms import split_valid_invalid

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", default="data/raw/sales.csv")
    parser.add_argument("--out", default="data/curated")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("glue-local-run").getOrCreate())
    raw = (spark.read.option("header", "true")
           .option("inferSchema", "true").csv(args.raw))
    curated, rejected = split_valid_invalid(raw)
    rejected_count = rejected.count()
    print(f"Rows rejected: {rejected_count}")
    if rejected_count:
        rejected.show(truncate=False)
    (curated.coalesce(1).write.mode("overwrite")
     .partitionBy("year", "month", "day").parquet(args.out))
    print(f"Wrote {curated.count()} rows -> {args.out}")
    spark.stop()

if __name__ == "__main__":
    main()
