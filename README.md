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
 processed files — but only
 via a DynamicFrame read;
 see "Bookmarks" below)                                    |
                                                                v
                                                        Athena (sql/athena_queries.sql)
                                                        via Glue Data Catalog
```

## Files

```
src/glue_job.py             Glue-runtime job (DynamicFrame + bookmarks)
src/transforms.py           shared cleansing + valid/invalid split (plain PySpark)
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

## Bookmarks: the read path matters

Enabling job bookmarks is not enough on its own. Glue's bookmark store
only tracks reads that go through the **DynamicFrame source API with a
`transformation_ctx`** — `create_dynamic_frame.from_options(...,
transformation_ctx="read_raw")`, as in `src/glue_job.py`. A plain
`spark.read.csv` on the same prefix **bypasses the tracker entirely**:
bookmarks stay enabled, the job still succeeds, and every rerun silently
re-reads the whole raw prefix, so the "incremental" load is incremental
in name only.

The same rule applies to the write side: the job writes through a
DynamicFrame with its own `transformation_ctx`, and `job.commit()` is
what persists the processed-file list. To force a full reload, reset
the bookmark in the Glue console (job -> Runs -> Reset bookmark) rather
than deleting output files. Full settings are in
`infra/glue_job_args.md`.

Two ordering rules keep bookmarks honest. A rerun with **no new
files** reads an empty DynamicFrame with no columns at all — the job
treats that as a clean no-op (`is_empty_extract()` in
`src/transforms.py`), commits, and exits successfully, instead of
failing on "missing required columns" and never advancing the
bookmark. And the row count for the log is taken **before** the
write, never after: a `count()` after the write recomputes the whole
lineage, and if that logging step throws, `job.commit()` is skipped
even though the data landed — the next run then reprocesses the same
files and appends a duplicate copy of every row.

## Bad rows: split out, not silently absorbed

The first version of the transform only filtered `quantity > 0`. A row
with an unparseable `sale_date` or `unit_price` cast to NULL and still
landed in the curated output — NULL `year`/`month`/`day` partition
values, NULL `amount` — while a zero-quantity row vanished with no
trace. Both failure modes are silent, and the NULL partitions then
poison every Athena query that forgets to exclude them.

`split_valid_invalid()` in `src/transforms.py` returns both sides
instead: valid rows cleansed as before, and invalid rows in their
original shape plus a `rejection_reason` naming every rule they broke
(missing `sale_id`, unparseable date, quantity missing, fractional
or <= 0, unit_price missing, negative or sub-cent). Failed casts produce NULL
in Spark, so checking the parsed columns catches absent values and
unparseable text in one test. Quantity needs one extra guard: it is
parsed as a decimal and compared with its truncated value, because
casting straight to int truncates instead of failing —
`cast("2.9" as int)` is 2, so a fractional quantity used to land in
curated as a whole number with `amount` computed on the truncated
value. `"2.0"` still passes: its value really is whole. Unit price is
guarded the same way against the mirror-image cast: straight to
`decimal(12,2)` it rounds instead of failing, so `"10.999"` used to
land as 11.00; parsed wide and compared with its cent-exact value,
a sub-cent price is rejected while `"10.990"` still passes. Duplicate
`sale_id`s get the same treatment: there is no `updated_at` to say
which version is newer, so two otherwise-valid rows sharing an id
but differing in date, quantity, price or any other column are both
rejected as conflicting duplicates — `dropDuplicates` alone would
keep an arbitrary one and curated revenue would depend on shuffle
order. Exact duplicates still collapse to one row (the id is trimmed
first, so `" S1"` and `"S1"` are the same sale). Both callers log the rejected count, and the local
runner prints the rejected rows; writing them to a quarantine prefix
is the natural next step. A raw extract missing a required column
fails before any Spark job starts, with the missing names listed.

## Testing the transform

The cleansing logic lives in `src/transforms.py` as plain PySpark —
no `awsglue` imports — precisely so it can be unit-tested without an
AWS account. The Glue job (`src/glue_job.py`) is thin glue around it:
DynamicFrame in, `transform()`, DynamicFrame out. Keep it that way —
every rule worth testing lives in `transform()`, so a test written
once covers both the local runner and the deployed job.

A test needs only a local Spark session:

```python
# tests/test_transforms.py
import pytest
from pyspark.sql import SparkSession
from src.transforms import transform

@pytest.fixture(scope="module")
def spark():
    return (SparkSession.builder.master("local[2]")
            .appName("transform-tests").getOrCreate())

def test_dedupe_amount_and_date_parts(spark):
    raw = spark.createDataFrame([
        ("S1", "2026-01-05", 2, "10.00"),
        ("S1", "2026-01-05", 2, "10.00"),   # exact duplicate
        ("S2", "2026-01-06", 0, "5.00"),    # zero quantity: rejected
        ("S3", "2026-01-06", 3, "7.50"),
    ], ["sale_id", "sale_date", "quantity", "unit_price"])
    out = transform(raw)
    assert out.count() == 2
    s3 = out.filter("sale_id = 'S3'").collect()[0]
    assert float(s3["amount"]) == 22.50
    assert (s3["year"], s3["month"], s3["day"]) == (2026, 1, 6)
```

```bash
python -m pytest tests/        # from the repo root
```

Two things the tests deliberately do **not** assert:

- **Which duplicate survives.** Only exact duplicates reach the
  dedupe now — conflicting versions of a `sale_id` are rejected
  before it — so the surviving row's values are the same whichever
  copy `dropDuplicates` keeps. Test the row count and values, not
  the identity of the kept row. (If "latest wins" ever matters, the
  source needs an `updated_at` and the dedupe an explicit ordering,
  as in the kafka-spark-streaming-pipeline loader.)
- **The Glue job itself.** `glue_job.py` imports `awsglue`, which
  does not exist outside the Glue runtime, so it cannot run locally.
  That is fine as long as it stays thin: anything untestable in the
  job file is a sign logic leaked out of `transforms.py`.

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
  schedule tick — but only when the read goes through the DynamicFrame
  API (see "Bookmarks: the read path matters" above). A DataFrame-API
  read silently disables the whole mechanism.
