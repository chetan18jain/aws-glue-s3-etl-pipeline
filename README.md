# AWS Glue + S3 ETL Pipeline

A personal portfolio project: a serverless-style ETL on the AWS data
stack — raw extracts land in **S3**, an **AWS Glue PySpark job** cleanses
and writes **partitioned Parquet** back to S3, and **Athena** queries the
result. The transformation also runs locally in plain PySpark, so the
whole flow can be demoed without an AWS account.

## Architecture

```
S3 raw bucket                 Glue job (PySpark)              S3 curated bucket
sales/*.csv   ------------->  dedupe, types, amount,   ---->  Parquet partitioned
(bookmarks track               date parts                     by year/month/day
 processed files)                                               |
                                                                v
                                                        Athena (sql/athena_queries.sql)
                                                        via Glue Data Catalog
```

## Files

```
src/glue_job.py             Glue-runtime job (DynamicFrame + bookmarks)
src/local_run.py            identical transform, plain PySpark, local folders
src/generate_sample_data.py sample raw sales CSV
sql/athena_queries.sql      example Athena queries over the output
infra/glue_job_args.md      job arguments, bookmark and run settings
```

## Run it locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python src/generate_sample_data.py --out data/raw
spark-submit src/local_run.py --raw data/raw/sales.csv --out data/curated
# output lands in data/curated/year=2026/month=1/day=.../*.parquet
```

## Deploy sketch (AWS)

1. Create raw and curated buckets; upload extracts to the raw prefix.
2. Create the Glue job from `src/glue_job.py` with the arguments in
   `infra/glue_job_args.md`; enable job bookmarks.
3. Run a Glue crawler over the curated prefix to create the
   `sales_curated` catalog table (or use partition projection).
4. Query from Athena with `sql/athena_queries.sql`.

## Cost / performance notes

- **Partitioning cuts scan cost** — Athena charges per byte scanned;
  partitioning by `year/month/day` and always filtering on those
  columns prunes most of the data before it is read.
- **File size matters as much as format** — tiny Parquet files multiply
  S3 GETs and planning time. The job coalesces to one file per
  partition at demo scale; at production scale target ~100-500 MB
  files (repartition by size, not a fixed count).
- **Parquet + column pruning** — queries only read the columns they
  reference, unlike the raw CSV layer where every query scans full
  rows.
- **Bookmarks over reprocessing** — Glue bookmarks make reruns
  incremental: you pay to process each raw file once, not on every
  schedule tick.
