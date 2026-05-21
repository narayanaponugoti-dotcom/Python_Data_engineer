"""
glue_bronze_streaming.py  (Free Tier Version)
----------------------------------------------
AWS Glue Streaming Job — Layer 1 (Bronze)

Kafka source : Local Kafka (Docker) exposed via ngrok OR EC2 t2.micro Kafka
Writes to    : s3://YOUR-BUCKET/bronze/orders/
Checkpoint   : s3://YOUR-BUCKET/checkpoints/bronze/

HOW LOCAL KAFKA CONNECTS TO AWS GLUE:
  Glue runs in AWS cloud and CANNOT reach localhost:9092 directly.
  Two free options to bridge this:

  OPTION A — ngrok (easiest, free):
    1. Install ngrok: https://ngrok.com/download  (free account)
    2. Run: ngrok tcp 9092
    3. You get a URL like: tcp://0.tcp.ngrok.io:15432
    4. Set Glue job param --kafka_broker = 0.tcp.ngrok.io:15432
    5. Keep ngrok running while Glue job runs

  OPTION B — EC2 t2.micro (always free tier):
    1. Launch EC2 t2.micro (Amazon Linux 2, free tier)
    2. Install Docker on EC2, run docker-compose there
    3. Set Glue job param --kafka_broker = EC2-PUBLIC-IP:9092
    4. Open port 9092 in EC2 security group inbound rules
    See SOP.md Phase 2B for detailed steps.
"""

import sys
import logging
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col, from_json, current_timestamp,
    year, month, dayofmonth, hour
)
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, DoubleType
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "kafka_broker",        # ngrok: 0.tcp.ngrok.io:PORT  or  EC2: IP:9092
    "kafka_topic",
    "s3_bronze_path",
    "s3_checkpoint_path",
])

sc      = SparkContext()
glueCtx = GlueContext(sc)
spark   = glueCtx.spark_session
job     = Job(glueCtx)
job.init(args["JOB_NAME"], args)

ORDER_SCHEMA = StructType([
    StructField("order_id",        IntegerType(), True),
    StructField("user_id",         IntegerType(), True),
    StructField("product",         StringType(),  True),
    StructField("category",        StringType(),  True),
    StructField("quantity",        IntegerType(), True),
    StructField("unit_price",      DoubleType(),  True),
    StructField("total_amount",    DoubleType(),  True),
    StructField("status",          StringType(),  True),
    StructField("city",            StringType(),  True),
    StructField("payment_method",  StringType(),  True),
    StructField("event_timestamp", StringType(),  True),
])

log.info(f"Connecting to Kafka broker: {args['kafka_broker']}")

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", args["kafka_broker"])
    .option("subscribe", args["kafka_topic"])
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", 10000)
    .option("failOnDataLoss", "false")
    .load()
)

parsed = (
    raw_stream
    .select(
        from_json(col("value").cast("string"), ORDER_SCHEMA).alias("data"),
        col("timestamp").alias("kafka_ingest_time"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
    )
    .select(
        "data.*", "kafka_ingest_time", "kafka_partition",
        "kafka_offset", current_timestamp().alias("bronze_load_time")
    )
    .withColumn("ingest_year",  year(col("kafka_ingest_time")))
    .withColumn("ingest_month", month(col("kafka_ingest_time")))
    .withColumn("ingest_day",   dayofmonth(col("kafka_ingest_time")))
    .withColumn("ingest_hour",  hour(col("kafka_ingest_time")))
)

query = (
    parsed.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", args["s3_bronze_path"])
    .option("checkpointLocation", args["s3_checkpoint_path"])
    .partitionBy("ingest_year", "ingest_month", "ingest_day", "ingest_hour")
    .trigger(processingTime="60 seconds")
    .start()
)

log.info("Bronze streaming job running...")
query.awaitTermination()
job.commit()
