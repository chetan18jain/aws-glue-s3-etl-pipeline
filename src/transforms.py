"""Shared cleansing transform for the Glue S3 ETL pipeline.

Plain PySpark only — no awsglue imports — so both the AWS Glue job
(src/glue_job.py) and the local runner (src/local_run.py) use the exact
same transformation. Previously each file carried its own inline copy
of transform(); the two could drift apart silently (the local copy was
already missing the docstring). One definition, two callers.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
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
