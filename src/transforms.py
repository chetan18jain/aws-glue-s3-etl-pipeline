"""Shared cleansing transform for the Glue S3 ETL pipeline.

Plain PySpark only — no awsglue imports — so both the AWS Glue job
(src/glue_job.py) and the local runner (src/local_run.py) use the exact
same transformation. Previously each file carried its own inline copy
of transform(); the two could drift apart silently (the local copy was
already missing the docstring). One definition, two callers.

Bad rows are split out, not silently absorbed. The original transform
only filtered ``quantity > 0``: a row with an unparseable sale_date or
unit_price cast to NULL and still landed in the curated output — with
NULL year/month/day partition values and a NULL amount — while a
zero-quantity row vanished with no trace. ``split_valid_invalid``
returns both sides: valid rows cleansed as before, invalid rows in
their original shape plus a ``rejection_reason`` naming every rule
they broke, so callers can count (and later quarantine) them.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

REQUIRED_COLUMNS = ("sale_id", "sale_date", "quantity", "unit_price")


def is_empty_extract(columns) -> bool:
    """True when a read came back with no schema at all.

    With job bookmarks on, a rerun with no new raw files reads an
    empty DynamicFrame whose DataFrame has no columns. That is a
    legitimate "nothing new" run, not a schema error — callers check
    this first and finish as a clean no-op, instead of letting
    validate_columns() report every required column missing and fail
    the job (which also skips job.commit(), so the bookmark never
    advances and every scheduled rerun fails the same way). A read
    with SOME columns is not empty: a renamed/missing required column
    must still fail loudly in validate_columns().
    """
    return len(columns) == 0


def validate_columns(columns) -> None:
    """Fail loudly, before any Spark job starts, on a renamed column.

    ``df.columns`` is known from the header/schema alone, so a raw
    extract missing (or renaming) a required column raises here with
    the missing names listed, instead of surfacing later as a cryptic
    AnalysisException from inside the transformation.
    """
    missing = [c for c in REQUIRED_COLUMNS if c not in columns]
    if missing:
        raise ValueError(
            f"raw sales data is missing required column(s): "
            f"{', '.join(missing)} (got: {', '.join(columns)})")


def split_valid_invalid(df: DataFrame):
    """Split raw sales into (valid cleansed, invalid with reasons).

    A row is invalid when its sale_id is missing/blank, its sale_date
    does not parse, its quantity is missing, fractional or <= 0, or
    its unit_price is missing, negative, or not exact to the cent. Casts that fail produce
    NULL in Spark, so checking the parsed columns for NULL catches
    both absent values and unparseable text ("12/13/2026", "ten") in
    one test.

    Quantity is parsed as a decimal first, never cast straight to
    int: Spark truncates on cast, so ``cast("2.9" as int)`` is 2, not
    NULL — a fractional quantity (weighed goods, a misplaced decimal
    point) used to land in curated as a whole number with the amount
    computed on the truncated value, and nothing anywhere said so.
    Parsing wide and comparing against the truncated value rejects
    2.9 while still accepting "2.0", whose value really is whole.

    Unit price gets the same treatment for the mirror-image reason:
    casting straight to decimal(12,2) ROUNDS instead of failing, so
    "10.999" used to land in curated as 11.00 with amount computed on
    a price nobody charged. Parsing wide and comparing against the
    cent-exact value rejects sub-cent prices while still accepting
    "10.990", whose value really is exact to the cent.

    Duplicate sale_ids are only deduped when they agree. There is no
    updated_at column to say which version is newer, so when two
    otherwise-valid rows share a sale_id but differ in date, quantity,
    price or any other column, dropDuplicates would keep an arbitrary
    one and curated revenue would depend on shuffle order. Both
    versions are rejected as conflicting duplicates instead; exact
    duplicates (including "2" vs "2.0", which parse to the same
    value) still collapse to one row. The key is trimmed first, so
    " S1" and "S1" are the same sale, not two sales.
    """
    validate_columns(df.columns)
    typed = (df
             .withColumn("_sale_id",
                         F.trim(F.col("sale_id").cast("string")))
             .withColumn("_sale_date", F.to_date("sale_date"))
             .withColumn("_quantity_decimal",
                         F.col("quantity").cast("decimal(38,18)"))
             .withColumn("_quantity",
                         F.col("_quantity_decimal").cast("int"))
             .withColumn("_unit_price_wide",
                         F.col("unit_price").cast("decimal(38,18)"))
             .withColumn("_unit_price",
                         F.col("_unit_price_wide").cast("decimal(12,2)")))
    # concat_ws skips NULLs, so each broken rule contributes its
    # reason and a clean row ends up with an empty string.
    reason = F.concat_ws(
        "; ",
        F.when(F.col("_sale_id").isNull() | (F.col("_sale_id") == ""),
               F.lit("missing sale_id")),
        F.when(F.col("_sale_date").isNull(),
               F.lit("unparseable sale_date")),
        # Fractional test: decimal != its bigint truncation. For a
        # value too large for bigint the cast is NULL and the
        # comparison is NULL, but the too-large check below still
        # fires (TRUE OR NULL is TRUE), so no row slips through.
        F.when(F.col("_quantity_decimal").isNull()
               | (F.col("_quantity_decimal") <= 0)
               | (F.col("_quantity_decimal")
                  != F.col("_quantity_decimal").cast("bigint")),
               F.lit("quantity missing, fractional or <= 0")),
        F.when(F.col("_quantity_decimal") > 2147483647,
               F.lit("quantity too large")),
        # Sub-cent test: wide != cent-exact cast means the cast
        # would round. For a price too large for decimal(12,2) the
        # cast is NULL and the comparison is NULL, but the too-large
        # check still fires (TRUE OR NULL is TRUE).
        F.when(F.col("_unit_price_wide").isNull()
               | (F.col("_unit_price_wide") < 0)
               | (F.col("_unit_price_wide") != F.col("_unit_price")),
               F.lit("unit_price missing, negative or sub-cent")),
        F.when(F.col("_unit_price_wide") > 9999999999.99,
               F.lit("unit_price too large")),
    )
    checked = typed.withColumn("rejection_reason", reason)

    # Conflicting-duplicate check, over otherwise-valid rows only: a
    # valid row paired with an already-rejected row of the same id is
    # not a conflict, the bad version is already out. countDistinct
    # over a struct of the parsed values (plus every other column,
    # compared exactly) counts distinct versions per sale_id; more
    # than one means the versions disagree and neither can be trusted
    # to be the sale. The left join leaves _versions NULL for rows
    # that were already invalid (their _sale_id matches no candidate
    # group, or is NULL/blank), and NULL > 1 is not true, so their
    # original reasons stand alone.
    extra_columns = [c for c in df.columns if c not in REQUIRED_COLUMNS]
    version = F.struct(
        F.col("_sale_date"), F.col("_quantity_decimal"),
        F.col("_unit_price_wide"),
        *[F.col(c).cast("string") for c in extra_columns])
    versions = (checked.filter(F.col("rejection_reason") == "")
                .groupBy("_sale_id")
                .agg(F.countDistinct(version).alias("_versions")))
    checked = checked.join(versions, on="_sale_id", how="left")
    checked = checked.withColumn(
        "rejection_reason",
        F.concat_ws(
            "; ",
            F.when(F.col("rejection_reason") != "",
                   F.col("rejection_reason")),
            F.when(F.col("_versions") > 1,
                   F.lit("conflicting duplicate sale_id"))))

    # Invalid rows keep every original column (evidence, not the
    # half-parsed version) plus the reasons; they are not deduped —
    # two identical bad rows are two bad rows.
    invalid = checked.filter(F.col("rejection_reason") != "").select(
        *df.columns, "rejection_reason")

    valid = (checked.filter(F.col("rejection_reason") == "")
             .dropDuplicates(["_sale_id"])
             .withColumn("sale_id", F.col("_sale_id"))
             .withColumn("sale_date", F.col("_sale_date"))
             .withColumn("quantity", F.col("_quantity"))
             .withColumn("unit_price", F.col("_unit_price"))
             .withColumn("amount", F.col("quantity") * F.col("unit_price"))
             .withColumn("year", F.year("sale_date"))
             .withColumn("month", F.month("sale_date"))
             .withColumn("day", F.dayofmonth("sale_date"))
             .drop("_sale_id", "_sale_date", "_quantity",
                   "_quantity_decimal", "_unit_price",
                   "_unit_price_wide", "_versions",
                   "rejection_reason")
             # The versions join moves _sale_id to the front; restore
             # the original column order plus the derived columns.
             .select(*df.columns, "amount", "year", "month", "day"))
    return valid, invalid


def transform(df: DataFrame) -> DataFrame:
    """Cleanse raw sales: dedupe, type, derive amount + date parts.

    Returns only the valid rows; use split_valid_invalid() when the
    rejected rows (and why they were rejected) matter.
    """
    valid, _invalid = split_valid_invalid(df)
    return valid
