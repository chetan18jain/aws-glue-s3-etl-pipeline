"""AWS Glue PySpark job: S3 raw CSV -> cleansed, partitioned Parquet.

Reads raw sales extracts from the raw bucket, applies the shared
cleansing rules, and writes Parquet partitioned by year/month/day to
the curated bucket for Athena. Job bookmarks are enabled so reruns
only process new raw files (see infra/glue_job_args.md).

This file targets the Glue runtime (awsglue modules); the identical
transformation runs locally via src/local_run.py. Both import the
shared transform from src/transforms.py (plain PySpark only).
"""
import os
import sys
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

# The job script's own directory is not guaranteed to be on sys.path
# in the Glue runtime; add it so the shared transform is importable.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from transforms import transform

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
