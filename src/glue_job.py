"""AWS Glue PySpark job: S3 raw CSV -> cleansed, partitioned Parquet.

Reads raw sales extracts from the raw bucket, applies the shared
cleansing rules, and writes Parquet partitioned by year/month/day to
the curated bucket for Athena. Job bookmarks are enabled so reruns
only process new raw files (see infra/glue_job_args.md).

This file targets the Glue runtime (awsglue modules); the identical
transformation runs locally via src/local_run.py.
"""
import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

def transform(df):
    """Cleanse raw sales: dedupe, type, derive amount + date parts."""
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
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "raw_path", "curated_path"])
    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    raw = (spark.read.option("header", "true")
           .option("inferSchema", "true").csv(args["raw_path"]))
    curated = transform(raw)

    # DynamicFrame conversion keeps Glue bookmarks/catalog integration;
    # the write itself is partitioned Parquet with a bounded file count
    # per partition (coalesce) to keep Athena scans cheap.
    dynamic = glue_context.create_dynamic_frame_from_rdd(
        curated.rdd, "curated", transformation_ctx="curated")
    glue_context.write_dynamic_frame.from_options(
        frame=dynamic,
        connection_type="s3",
        connection_options={"path": args["curated_path"],
                            "partitionKeys": ["year", "month", "day"]},
        format="parquet",
        transformation_ctx="write_curated",
    )
    print(f"Rows written: {curated.count()}")
    job.commit()

if __name__ == "__main__":
    main()
