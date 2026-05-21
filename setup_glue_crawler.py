"""
setup_glue_crawler.py
---------------------
Utility script — run once from your local machine using AWS CLI credentials.
Creates and starts Glue Crawlers for Silver and Gold S3 layers.
These crawlers auto-register tables in the Glue Data Catalog → queryable via Athena.

Prerequisites:
    pip install boto3
    aws configure   (set your AWS credentials)
"""

import boto3
import time
import yaml
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s — %(message)s")
log = logging.getLogger(__name__)

with open("C:\\Users\\naray\\OneDrive\\Desktop\\ETL_prject\\aws\\config.yaml", "r") as f:
    cfg = yaml.safe_load(f)

AWS_REGION    = cfg["aws"]["region"]
S3_BUCKET     = cfg["aws"]["s3_bucket"]
GLUE_ROLE_ARN = cfg["aws"]["glue_role_arn"]
DB_NAME       = cfg["glue"]["database_name"]

glue = boto3.client("glue", region_name=AWS_REGION)


# ─────────────────────────────────────────────────────────────────────────────
# Helper: create Glue database if not exists
# ─────────────────────────────────────────────────────────────────────────────
def create_database():
    try:
        glue.create_database(DatabaseInput={"Name": DB_NAME})
        log.info(f"Glue database created: {DB_NAME}")
    except glue.exceptions.AlreadyExistsException:
        log.info(f"Glue database already exists: {DB_NAME}")


# ─────────────────────────────────────────────────────────────────────────────
# Helper: create a crawler
# ─────────────────────────────────────────────────────────────────────────────
def create_crawler(crawler_name: str, s3_path: str, table_prefix: str):
    try:
        glue.create_crawler(
            Name=crawler_name,
            Role=GLUE_ROLE_ARN,
            DatabaseName=DB_NAME,
            Targets={"S3Targets": [{"Path": s3_path}]},
            TablePrefix=table_prefix,
            SchemaChangePolicy={
                "UpdateBehavior": "UPDATE_IN_DATABASE",
                "DeleteBehavior": "LOG",
            },
            RecrawlPolicy={"RecrawlBehavior": "CRAWL_NEW_FOLDERS_ONLY"},
            Schedule="cron(0/30 * * * ? *)",   # every 30 minutes
        )
        log.info(f"Crawler created: {crawler_name} → {s3_path}")
    except glue.exceptions.AlreadyExistsException:
        log.info(f"Crawler already exists: {crawler_name}")


# ─────────────────────────────────────────────────────────────────────────────
# Helper: start crawler and wait
# ─────────────────────────────────────────────────────────────────────────────
def run_crawler(crawler_name: str):
    log.info(f"Starting crawler: {crawler_name}")
    glue.start_crawler(Name=crawler_name)

    while True:
        response = glue.get_crawler(Name=crawler_name)
        state    = response["Crawler"]["State"]
        log.info(f"  Crawler state: {state}")
        if state == "READY":
            log.info(f"  Crawler finished: {crawler_name}")
            break
        time.sleep(15)


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────
def main():
    create_database()

    crawlers = [
        {
            "name":   "crawler-silver-orders",
            "path":   f"s3://{S3_BUCKET}/silver/orders/",
            "prefix": "silver_",
        },
        {
            "name":   "crawler-gold-hourly-revenue",
            "path":   f"s3://{S3_BUCKET}/gold/hourly_revenue/",
            "prefix": "gold_",
        },
        {
            "name":   "crawler-gold-product-summary",
            "path":   f"s3://{S3_BUCKET}/gold/product_summary/",
            "prefix": "gold_",
        },
        {
            "name":   "crawler-gold-city-summary",
            "path":   f"s3://{S3_BUCKET}/gold/city_summary/",
            "prefix": "gold_",
        },
        {
            "name":   "crawler-gold-payment-summary",
            "path":   f"s3://{S3_BUCKET}/gold/payment_summary/",
            "prefix": "gold_",
        },
    ]

    for c in crawlers:
        create_crawler(c["name"], c["path"], c["prefix"])

    log.info("\nRunning all crawlers sequentially...")
    for c in crawlers:
        run_crawler(c["name"])

    log.info("\nAll crawlers completed. Tables registered in Glue Catalog.")
    log.info(f"Open Athena → select database '{DB_NAME}' → run SQL queries.")


if __name__ == "__main__":
    main()
