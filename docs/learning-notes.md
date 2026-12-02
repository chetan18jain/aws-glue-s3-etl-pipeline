# Learning notes — AWS Glue + S3 ETL to Athena

What this project taught me, file by file, in my own words. These notes
are the thinking behind the code — the design decisions, the traps, and
the one-line answers I want to be able to give in an interview.

## The one-sentence architecture

The AWS counterpart of Project 1: raw sales CSVs land in an S3 raw
prefix, a Glue PySpark job cleanses them and writes Parquet
partitioned by year/month/day to a curated prefix, a Glue crawler
registers the layout in the Data Catalog, and Athena queries it with
serverless SQL billed per byte scanned. No cluster to manage — Glue
runs Spark for you, S3 is the storage, Athena is the query engine.
The same transform also runs locally in plain PySpark
(`local_run.py`), so the project is demoable without an AWS account.

## Glue: managed Spark, and the runtime difference

`src/glue_job.py` — the core file.

- No `SparkSession.builder`: Glue gives you a managed Spark env.
  `SparkContext()` → `GlueContext(sc)` → `spark =
  glue_context.spark_session`.
- `getResolvedOptions(sys.argv, ["JOB_NAME", "raw_path",
  "curated_path"])` reads the arguments Glue passes the job.
  `--JOB_NAME` is auto-supplied; the two path args keep the script
  environment-agnostic — same script for dev/prod, different args.
- `GlueContext` = Spark + Glue extras (DynamicFrames, catalog,
  bookmarks) — but only through Glue's own APIs. That "only" is the
  whole lesson of this file.

## Bookmarks: the incremental mechanism — and the correction

Bookmarks are Glue job state: which input files were already
processed. With bookmarks enabled, a rerun reads ONLY new files.
`job.init()` opens the bookmark state; `job.commit()` at the end is
the save point. Crash before commit → bookmark not advanced → the
same files are read again next run: at-least-once behaviour at FILE
level.

The original version of this job read with plain `spark.read.csv`.
That was a real flaw, and it matters enough to spell out:

1. **Bookmarks only track reads made through Glue's source API.**
   The read must go through `create_dynamic_frame.from_options`
   with a stable `transformation_ctx` — here
   `transformation_ctx="read_raw"`. Converting to a DynamicFrame
   AFTER a plain Spark read does not retroactively make the read
   bookmark-aware. As originally written, the bookmark story largely
   didn't hold: the read bypassed the tracker and every run would
   re-read the whole prefix.
2. **In-job dedupe does not make the output idempotent.** The
   overview notes once said "dedupe on sale_id protects the output"
   on reprocessing — only half true. `dropDuplicates` works WITHIN
   one run's DataFrame. If a file is re-read on a rerun and written
   again (append), duplicates land in S3 anyway. True retry safety
   needs an idempotent write strategy (overwrite partition / merge /
   dedupe downstream), not just in-job dedupe. Bookmarks track
   INPUT; they don't make the OUTPUT idempotent.
3. Reset bookmark (console) = full reload. Trap: resetting does NOT
   delete existing curated output — clear/replace it yourself or
   you get duplicates and stale rows.

The current code reads via the DynamicFrame source API with
`transformation_ctx="read_raw"`, converts with `.toDF()`, applies the
shared `transform()`, and writes back through a DynamicFrame with
`partitionKeys ["year", "month", "day"]`.

## The shared transform: one implementation, zero drift

`src/transforms.py` — plain PySpark only, no `awsglue` imports.
Imported by BOTH `glue_job.py` and `local_run.py`.

The original design had a drift trap: `local_run.py` tried to import
`transform()` out of `glue_job.py` with `importlib`, but importing a
module executes ALL its top-level code — including `from awsglue...`,
which doesn't exist outside the Glue runtime. So the import ALWAYS
failed locally and a second, inline COPY of the transform ran instead.
Change a rule in `glue_job.py`, forget the copy, and local tests
validate logic production doesn't run. Silent drift.

The fix is a third file holding ONLY the transform, imported by both
runners. Lesson line: separate transformation logic from execution
infrastructure — the Glue runner and the local runner are just shells
around shared logic. Local testing only means something if local and
production run the SAME logic.

The transform itself:

- `dropDuplicates(["sale_id"])` — keeps an arbitrary row if dupes
  differ (same caveat as Project 1's Silver dedupe; Project 4's
  loader keeps the LATEST row per key instead).
- `sale_date` → `to_date`; `quantity` → int; `unit_price` →
  `decimal(12,2)` — money is decimal, not double: controlled
  precision/scale.
- `amount = quantity * unit_price`, computed AFTER the casts — order
  matters.
- `year`/`month`/`day` derived from `sale_date` → become the
  partition keys on the write.
- Filter `quantity > 0` — which also drops NULL quantities via
  three-valued logic.
- `inferSchema` on the read is mostly wasted: the transform casts
  the important columns anyway, and inference costs an extra scan.
- The `count()` print after the write is an ACTION after the write
  already executed the lineage — it re-runs the whole transform just
  for a log line (same lesson as Project 1's bronze ingest). Job
  metrics / accumulators are the cheaper alternative.

## The local runner: parity, and its own trade-offs

`src/local_run.py` — argparse (`--raw`/`--out`) instead of
`getResolvedOptions`; `SparkSession.builder` instead of
`GlueContext`.

- Plain DataFrameWriter: `coalesce(1).write.mode("overwrite")
  .partitionBy(year, month, day).parquet(...)` — the same
  year=/month=/day= layout as the Glue write.
- `overwrite` = full reload every local run (fine for a demo) vs
  Glue's bookmark-driven incremental processing.
- `coalesce(1)`: one file per partition — great for eyeballing demo
  output, funnels everything through one task, does not scale.
- `spark.stop()` here because the local script owns its session;
  Glue manages its own runtime lifecycle.

## Config, catalog, and Athena economics

`infra/glue_job_args.md` + `sql/athena_queries.sql` — three concepts
that work together; don't confuse them:

1. **BOOKMARKS** — Glue job state: which input files were already
   processed. Needs BOTH the job-level "Enable" setting AND
   bookmark-aware source reads in code. `job.commit()` saves
   progress.
2. **CATALOG PARTITIONS** — metadata in the Glue Data Catalog
   describing the year/month/day folder layout of the output.
3. **PARTITION PRUNING** — Athena using that metadata to skip
   irrelevant folders at query time. This is where the money is
   saved.

The config file pins the runtime (Glue 4.0 / Spark 3.3 / Python 3):
same script, predictable behaviour; upgrades become deliberate.
Workers: G.1X = 1 DPU ≈ 4 vCPU / 16 GB, config uses 2. "Scale
workers, not worker size" — add parallel units first; bigger workers
only when individual tasks need the memory. Benchmark, don't guess.
Retries 1 + timeout 60 min: retries help transient failures only (a
code bug fails twice just as well); the timeout is a cost
circuit-breaker for a stuck run. A real config doc should also record
the IAM execution role (least privilege: read raw, write
curated/temp, catalog, CloudWatch, KMS if SSE-KMS), temp S3 prefix,
CloudWatch log group, encryption — most "mystery" Glue failures are
IAM, not code.

The catalog step: Athena never queries S3 paths — it queries a
catalog TABLE (name, schema, location, partition columns, format). A
crawler scans the curated prefix, infers schema, discovers
partitions, registers/updates the table. Alternatives: `MSCK REPAIR
TABLE` (manual partition discovery, slow with many partitions) or
partition projection (partitions computed from rules — no crawler, no
repair; layout must be predictable).

Athena economics: serverless, billed per data scanned → two levers:
partition pruning (fewer files) and Parquet column pruning (fewer
columns per file). Parquet helps twice: columnar (read only
referenced columns) + splittable/compressed. Every query in the SQL
file filters on the partition columns so Athena prunes before reading:

- Q1 (daily revenue, year+month filter): prunes to one month — cheap,
  the model query.
- Q2 (region/channel, month IN (1,2)): list filters prune too —
  scans 2 months.
- Q3 (top customers, year filter only): scans the whole year because
  the question IS year-wide; `LIMIT 20` caps OUTPUT rows, not input
  scanned — the aggregation runs over everything first.
- Q4 (rows per partition, NO filter): the expensive one — full-table
  scan by design (health check). Subtle flaw: a GROUP BY over the
  table can only list partitions that HAVE rows — a completely
  missing day never appears as 0. Cheaper/robust alternatives: SHOW
  PARTITIONS for metadata, or an ingestion audit table written by
  the job.

Lifecycle: 90-day expiry on RAW only — raw CSV is re-derivable input;
curated Parquet is the system of record. The risk to say out loud:
discover a transform bug on day 120 and the raw files needed to
reprocess are gone. Retention is a recovery/audit decision, not just
storage cost.

## The fixture: test data has to be able to fail

`src/generate_sample_data.py` — plain Python, seed 11, 150 sales rows
over 60 days from 2026-01-01: `sale_id`, `customer_id`, region (4),
channel (web/mobile/store), quantity 1–5, `unit_price` 199–9999,
`sale_date`. `random.Random(11)`: same seed → byte-identical CSV
every run, so demo outputs are comparable and bugs reproducible.
Direct contrast with Project 2's producer: unseeded randomness +
uuids, because a live stream should NOT repeat; a batch fixture
SHOULD. Same tool (randomness), opposite requirement.

The honest flaw: the fixture never tests the cleansing. `sale_id` is
sequential — always unique, so `dropDuplicates` never removes
anything. `quantity` is randint(1,5) — always positive, so the
`quantity > 0` filter never removes anything. The demo "proves" the
pipeline on data that can't fail its two cleansing rules. Compare
Project 1's generator, which deliberately weighted CANCELLED statuses
so the Gold filter had work to do. A fixture that exercises the rules
would add: ~5 duplicate `sale_id`s (with a DIFFERENT `customer_id` —
which also exposes that `dropDuplicates` keeps an arbitrary row when
dupes differ), quantities 0 and -2, one "not-a-date" date. (Careful:
the bad date becomes NULL after `to_date`, so year/month/day come
out NULL and the row lands in a null-partition — worth knowing before
running it.) Second flaw: ONE output file. Real raw zones receive
many extracts over time — and bookmarks are a per-file mechanism, so
a single `sales.csv` barely demonstrates them; splitting into 3
extract files would.

## Design decisions to quote in interviews

1. **Glue = managed Spark + bookmarks + catalog integration** —
   you trade control for zero cluster ops.
2. **The transform lives in a shared module** so local tests
   actually test production logic — separate transformation logic
   from execution infrastructure.
3. **Bookmarks = incremental by FILE, committed only on success**
   (`job.commit`) — and they only track reads through the
   DynamicFrame source API with a stable `transformation_ctx`.
4. **Bookmarks give at-least-once input processing; idempotent
   output is a separate design problem** — in-job dedupe alone
   doesn't protect a re-read file.
5. **Partitioning is a COST feature in Athena, not just
   organisation** — unfiltered queries pay full scans.
6. **DynamicFrame exists for Glue features** (bookmarks, catalog,
   schema handling); DataFrame is where the transform logic lives;
   the job converts between them.
7. **A test fixture earns its keep by triggering the rules it's
   meant to test** — clean data proves nothing about cleansing.

## Interview lines

- "Bookmarks live in the Glue APIs, not in Spark — read through
  DynamicFrame sources with a stable transformation_ctx, commit
  only on success."
- "fromDF/toDF convert; from_rdd is the clunky legacy route."
- "Bookmarks give at-least-once input processing; idempotent output
  is a separate design problem."
- "We run the same transform locally for free, fast iteration — and
  the transform lives in a shared module so local tests actually
  test production logic."
- "Bookmarks, catalog partitions, and pruning are three different
  mechanisms that chain: state, metadata, scan avoidance."
- "In Athena you pay for what you scan — partitioning is a billing
  feature."
- "A test fixture earns its keep by triggering the rules it's meant
  to test — clean data proves nothing about cleansing."
