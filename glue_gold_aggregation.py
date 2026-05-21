"""
glue_gold_aggregation.py
------------------------
AWS Glue Batch Job — Layer 3 (Gold)
Reads Silver Parquet → builds aggregated Gold tables → writes to S3.
These tables are registered in Glue Catalog and queried via Athena.

Reads from : s3://YOUR-BUCKET/silver/orders/
Writes to  : s3://YOUR-BUCKET/gold/hourly_revenue/
             s3://YOUR-BUCKET/gold/product_summary/
             s3://YOUR-BUCKET/gold/city_summary/
             s3://YOUR-BUCKET/gold/payment_summary/
Schedule   : Every 30 minutes via AWS Glue Trigger
"""

import sys
import logging
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col, date_trunc, count, sum as _sum,
    avg, max as _max, min as _min,
    round as _round, current_timestamp, lit
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "s3_silver_path",
    "s3_gold_path",
])

sc      = SparkContext()
glueCtx = GlueContext(sc)
spark   = glueCtx.spark_session
job     = Job(glueCtx)
job.init(args["JOB_NAME"], args)

GOLD = args["s3_gold_path"]

# ─────────────────────────────────────────────────────────────────────────────
# Read Silver
# ─────────────────────────────────────────────────────────────────────────────
log.info(f"Reading Silver layer from: {args['s3_silver_path']}")
silver_df = spark.read.parquet(args["s3_silver_path"])
silver_df.cache()
log.info(f"Silver records loaded: {silver_df.count()}")


# ─────────────────────────────────────────────────────────────────────────────
# GOLD TABLE 1 — Hourly Revenue Summary
# ─────────────────────────────────────────────────────────────────────────────
hourly_revenue = (
    silver_df
    .filter(col("status").isin("delivered", "shipped"))
    .withColumn("hour_window", date_trunc("hour", col("event_time")))
    .groupBy("hour_window", "category")
    .agg(
        count("order_id").alias("total_orders"),
        _round(_sum("total_amount"), 2).alias("total_revenue"),
        _round(avg("total_amount"), 2).alias("avg_order_value"),
        _round(_max("total_amount"), 2).alias("max_order_value"),
        _round(_min("total_amount"), 2).alias("min_order_value"),
    )
    .withColumn("gold_load_time", current_timestamp())
    .orderBy("hour_window", "category")
)

log.info("Writing Gold: hourly_revenue")
hourly_revenue.write.mode("overwrite").parquet(f"{GOLD}/hourly_revenue/")


# ─────────────────────────────────────────────────────────────────────────────
# GOLD TABLE 2 — Product Performance Summary
# ─────────────────────────────────────────────────────────────────────────────
product_summary = (
    silver_df
    .groupBy("product", "category")
    .agg(
        count("order_id").alias("total_orders"),
        _round(_sum("total_amount"), 2).alias("total_revenue"),
        _round(avg("unit_price"), 2).alias("avg_unit_price"),
        _sum("quantity").alias("total_units_sold"),
        count(
            col("order_id") if True else None
        ).alias("order_count"),
    )
    .withColumn("gold_load_time", current_timestamp())
    .orderBy(col("total_revenue").desc())
)

log.info("Writing Gold: product_summary")
product_summary.write.mode("overwrite").parquet(f"{GOLD}/product_summary/")


# ─────────────────────────────────────────────────────────────────────────────
# GOLD TABLE 3 — City-wise Order Distribution
# ─────────────────────────────────────────────────────────────────────────────
city_summary = (
    silver_df
    .groupBy("city", "status")
    .agg(
        count("order_id").alias("order_count"),
        _round(_sum("total_amount"), 2).alias("city_revenue"),
        _round(avg("total_amount"), 2).alias("avg_order_value"),
    )
    .withColumn("gold_load_time", current_timestamp())
    .orderBy("city", "status")
)

log.info("Writing Gold: city_summary")
city_summary.write.mode("overwrite").parquet(f"{GOLD}/city_summary/")


# ─────────────────────────────────────────────────────────────────────────────
# GOLD TABLE 4 — Payment Method Analysis
# ─────────────────────────────────────────────────────────────────────────────
payment_summary = (
    silver_df
    .groupBy("payment_method")
    .agg(
        count("order_id").alias("total_transactions"),
        _round(_sum("total_amount"), 2).alias("total_value"),
        _round(avg("total_amount"), 2).alias("avg_transaction_value"),
    )
    .withColumn("gold_load_time", current_timestamp())
    .orderBy(col("total_transactions").desc())
)

log.info("Writing Gold: payment_summary")
payment_summary.write.mode("overwrite").parquet(f"{GOLD}/payment_summary/")

silver_df.unpersist()
log.info("All Gold tables written successfully.")
job.commit()
