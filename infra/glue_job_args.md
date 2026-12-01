# Glue job configuration

Job: `sales-raw-to-curated` (Glue 4.0, Spark 3.3, Python 3)

## Default arguments

| Argument        | Value                                   | Notes |
|-----------------|-----------------------------------------|-------|
| `--JOB_NAME`    | `sales-raw-to-curated`                  | Passed automatically by Glue. |
| `--raw_path`    | `s3://<raw-bucket>/sales/`              | Input prefix; CSV extracts land here. |
| `--curated_path`| `s3://<curated-bucket>/sales_curated/`  | Output prefix; partitioned Parquet. |

Bucket names are placeholders — no real account IDs or bucket names are
recorded in this repo.

## Bookmarks and run settings

- **Job bookmarks: Enable.** With bookmarks on, `job.commit()` records
  the processed raw files in the bookmark store, so a rerun only reads
  files that arrived after the last successful run. Reset the bookmark
  (Glue console: job -> Runs -> Reset bookmark) to force a full reload.
  Bookmarks only track the read because `src/glue_job.py` reads through
  `create_dynamic_frame.from_options` with `transformation_ctx="read_raw"`;
  a plain `spark.read.csv` would bypass the tracker and re-read the
  whole prefix on every run.
- **Worker type:** G.1X, 2 workers is plenty for the demo volumes;
  scale workers, not worker size, for larger extracts.
- **Retries:** 1, with a job timeout of 60 minutes.
- **Catalog:** after the first run, register the curated prefix with a
  Glue crawler (or an MSCK/partition-projection setup) so Athena sees
  `sales_curated` with `year/month/day` partition columns.
- **Lifecycle:** put a 90-day expiry on the raw prefix only; curated
  Parquet is the system of record for Athena queries.
