"""AWS Glue PySpark job: S3 raw CSV -> cleansed, partitioned Parquet.

Reads raw sales extracts from the raw bucket, applies the shared
cleansing rules, and writes Parquet partitioned by year/month/day to
the curated bucket for Athena. Job bookmarks are enabled so reruns
only process new raw files (see infra/glue_job_args.md) — which only
works because the read goes through the Glue DynamicFrame source API
with a transformation_ctx; a plain spark.read.csv would bypass the
bookmark tracker entirely.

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
from transforms import is_empty_extract, split_valid_invalid

def main():
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "raw_path", "curated_path"])
    sc = SparkContext()
    glue_context = GlueContext(sc)
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    # Read through the DynamicFrame source API, not spark.read.csv:
    # only a DynamicFrame read with a transformation_ctx is tracked by
    # the job-bookmark store, so a rerun skips files processed in
    # earlier successful runs. The DataFrame API read bypasses
    # bookmarks entirely and would re-read the whole prefix every run.
    # "recurse": True picks up files in sub-prefixes under --raw_path.
    raw_dyf = glue_context.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={"paths": [args["raw_path"]],
                            "recurse": True},
        format="csv",
        format_options={"withHeader": True},
        transformation_ctx="read_raw",
    )
    raw = raw_dyf.toDF()
    if is_empty_extract(raw.columns):
        # Bookmarks left no new files: the read has no schema. That
        # is a clean no-op, not a missing-columns failure — commit so
        # the bookmark state persists and exit successfully.
        print("No new raw files since last run; nothing to do.")
        job.commit()
        return
    curated, rejected = split_valid_invalid(raw)
    # Bad rows no longer land in curated as NULL partitions; the
    # count in the job log is the trace they leave (see transforms.py).
    print(f"Rows rejected: {rejected.count()}")
    # Count BEFORE the write, never after. A count() after the write
    # recomputes the whole lineage (re-reading the raw files), and if
    # that logging step throws, job.commit() below is skipped even
    # though the data already landed — the bookmark does not advance,
    # so the next run reprocesses the same files and appends a second
    # copy of every row. Counting first keeps every failure on the
    # safe side of the write.
    rows_to_write = curated.count()

    # Write as a DynamicFrame so the partitioned Parquet write stays
    # inside Glue's catalog/bookmark machinery; coalesce bounds the
    # file count per partition to keep Athena scans cheap.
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
    print(f"Rows written: {rows_to_write}")
    job.commit()

if __name__ == "__main__":
    main()
