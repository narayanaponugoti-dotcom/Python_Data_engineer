"""
glue_silver_transform.py
------------------------
AWS Glue Batch Job — Layer 2 (Silver)
Reads Bronze Parquet from S3 → cleans, deduplicates, validates → writes Silver.

Reads from : s3://YOUR-BUCKET/bronze/orders/
Writes to  : s3://YOUR-BUCKET/silver/orders/
Schedule   : Every 15 minutes via AWS Glue Trigger
"""

import sys
import logging
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, to_timestamp, trim, lower, upper,
    when, lit, current_timestamp,
    row_number, desc
)
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "s3_bronze_path",
    "s3_silver_path",
    "s3_quarantine_path",
])

sc      = SparkContext()
glueCtx = GlueContext(sc)
spark   = glueCtx.spark_session
job     = Job(glueCtx)
job.init(args["JOB_NAME"], args)


# ─────────────────────────────────────────────────────────────────────────────
# STEP 1: Read Bronze
# ─────────────────────────────────────────────────────────────────────────────
log.info(f"Reading Bronze layer from: {args['s3_bronze_path']}")
bronze_df = spark.read.parquet(args["s3_bronze_path"])
log.info(f"Bronze record count: {bronze_df.count()}")


# ─────────────────────────────────────────────────────────────────────────────
# STEP 2: Separate bad records → Quarantine
# ─────────────────────────────────────────────────────────────────────────────
def tag_quality(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "quality_flag",
        when(col("order_id").isNull(),            lit("BAD_NULL_ORDER_ID"))
        .when(col("user_id").isNull(),             lit("BAD_NULL_USER_ID"))
        .when(col("total_amount") <= 0,            lit("BAD_NEGATIVE_AMOUNT"))
        .when(col("total_amount").isNull(),        lit("BAD_NULL_AMOUNT"))
        .when(col("product").isNull(),             lit("BAD_NULL_PRODUCT"))
        .when(col("event_timestamp").isNull(),     lit("BAD_NULL_TIMESTAMP"))
        .when(~col("status").isin(
            "placed","confirmed","shipped","delivered","cancelled"
        ),                                         lit("BAD_INVALID_STATUS"))
        .otherwise(lit("GOOD"))
    )

tagged_df    = tag_quality(bronze_df)
good_df      = tagged_df.filter(col("quality_flag") == "GOOD")
bad_df       = tagged_df.filter(col("quality_flag") != "GOOD")

bad_count    = bad_df.count()
log.info(f"Bad records quarantined: {bad_count}")

if bad_count > 0:
    bad_df.withColumn("quarantine_time", current_timestamp()) \
          .write.mode("append").parquet(args["s3_quarantine_path"])
    log.info(f"Bad records written to quarantine: {args['s3_quarantine_path']}")


# ─────────────────────────────────────────────────────────────────────────────
# STEP 3: Deduplicate (keep latest record per order_id)
# ─────────────────────────────────────────────────────────────────────────────
window_spec = Window.partitionBy("order_id").orderBy(desc("kafka_ingest_time"))

deduped_df = (
    good_df
    .withColumn("row_num", row_number().over(window_spec))
    .filter(col("row_num") == 1)
    .drop("row_num")
)
log.info(f"After dedup: {deduped_df.count()} records")


# ─────────────────────────────────────────────────────────────────────────────
# STEP 4: Clean and standardize
# ─────────────────────────────────────────────────────────────────────────────
silver_df = (
    deduped_df
    # Parse timestamp properly
    .withColumn("event_time", to_timestamp(col("event_timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"))

    # Standardize text fields
    .withColumn("product",        lower(trim(col("product"))))
    .withColumn("category",       lower(trim(col("category"))))
    .withColumn("city",           upper(trim(col("city"))))
    .withColumn("payment_method", lower(trim(col("payment_method"))))
    .withColumn("status",         lower(trim(col("status"))))

    # Round monetary values
    .withColumn("unit_price",   col("unit_price").cast("decimal(10,2)"))
    .withColumn("total_amount", col("total_amount").cast("decimal(10,2)"))

    # Add silver metadata
    .withColumn("silver_load_time", current_timestamp())
    .withColumn("data_source",      lit("kafka_msk_orders"))

    # Drop raw/meta columns not needed downstream
    .drop("event_timestamp", "quality_flag",
          "kafka_partition", "kafka_offset", "bronze_load_time")
)


# ─────────────────────────────────────────────────────────────────────────────
# STEP 5: Write Silver → partitioned by status
# ─────────────────────────────────────────────────────────────────────────────
log.info(f"Writing Silver layer to: {args['s3_silver_path']}")

(
    silver_df
    .write
    .mode("overwrite")
    .partitionBy("status")
    .parquet(args["s3_silver_path"])
)

log.info(f"Silver layer written successfully. Records: {silver_df.count()}")
job.commit()
