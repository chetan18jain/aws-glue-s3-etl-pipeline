"""Run the Glue job transformation locally in plain PySpark.

Same transform() as src/glue_job.py, minus the Glue runtime: reads the
sample CSV, writes the same partitioned Parquet layout to a local
folder so the output can be inspected (and loaded by Athena against S3
when deployed).

Usage:
  python src/generate_sample_data.py --out data/raw
  spark-submit src/local_run.py --raw data/raw/sales.csv --out data/curated
"""
import argparse, os, sys
from pyspark.sql import SparkSession
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Reuse the production transformation so local and Glue runs agree.
import importlib.util
spec = importlib.util.spec_from_file_location(
    "glue_transform", os.path.join(os.path.dirname(__file__), "glue_job.py"))
# awsglue is unavailable locally; fall back to an inline copy of transform.
try:
    glue_job = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(glue_job)
    transform = glue_job.transform
except ImportError:
    from pyspark.sql import functions as F
    def transform(df):
        return (df.dropDuplicates(["sale_id"])
                .withColumn("sale_date", F.to_date("sale_date"))
                .withColumn("quantity", F.col("quantity").cast("int"))
                .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
                .withColumn("amount", F.col("quantity") * F.col("unit_price"))
                .withColumn("year", F.year("sale_date"))
                .withColumn("month", F.month("sale_date"))
                .withColumn("day", F.dayofmonth("sale_date"))
                .filter(F.col("quantity") > 0))

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", default="data/raw/sales.csv")
    parser.add_argument("--out", default="data/curated")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("glue-local-run").getOrCreate())
    raw = (spark.read.option("header", "true")
           .option("inferSchema", "true").csv(args.raw))
    curated = transform(raw)
    (curated.coalesce(1).write.mode("overwrite")
     .partitionBy("year", "month", "day").parquet(args.out))
    print(f"Wrote {curated.count()} rows -> {args.out}")
    spark.stop()

if __name__ == "__main__":
    main()
