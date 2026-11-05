"""Create and run Glue crawlers for the configured Silver and Gold S3 paths."""

import logging
import time
from pathlib import Path

import boto3
import yaml

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s — %(message)s")
log = logging.getLogger(__name__)
CONFIG_PATH = Path(__file__).with_name("config.yaml")


def main() -> None:
    """Create the catalog database and crawlers, then start each crawler."""
    with CONFIG_PATH.open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    region = config["aws"]["region"]
    bucket = config["aws"]["s3_bucket"]
    role_arn = config["aws"]["glue_role_arn"]
    database = config["glue"]["database_name"]
    if "YOUR_" in bucket or "YOUR_" in role_arn:
        raise ValueError("Set your own S3 bucket and Glue role in config.yaml before deployment.")

    glue = boto3.client("glue", region_name=region)
    try:
        glue.create_database(DatabaseInput={"Name": database})
        log.info("Created Glue database: %s", database)
    except glue.exceptions.AlreadyExistsException:
        log.info("Glue database already exists: %s", database)

    crawlers = [
        ("crawler-silver-orders", f"s3://{bucket}/silver/orders/", "silver_"),
        ("crawler-gold-hourly-revenue", f"s3://{bucket}/gold/hourly_revenue/", "gold_"),
        ("crawler-gold-product-summary", f"s3://{bucket}/gold/product_summary/", "gold_"),
        ("crawler-gold-city-summary", f"s3://{bucket}/gold/city_summary/", "gold_"),
        ("crawler-gold-payment-summary", f"s3://{bucket}/gold/payment_summary/", "gold_"),
    ]

    for name, s3_path, prefix in crawlers:
        try:
            glue.create_crawler(
                Name=name,
                Role=role_arn,
                DatabaseName=database,
                Targets={"S3Targets": [{"Path": s3_path}]},
                TablePrefix=prefix,
                SchemaChangePolicy={"UpdateBehavior": "UPDATE_IN_DATABASE", "DeleteBehavior": "LOG"},
                RecrawlPolicy={"RecrawlBehavior": "CRAWL_NEW_FOLDERS_ONLY"},
            )
            log.info("Created crawler %s for %s", name, s3_path)
        except glue.exceptions.AlreadyExistsException:
            log.info("Crawler already exists: %s", name)

    for name, _, _ in crawlers:
        state = glue.get_crawler(Name=name)["Crawler"]["State"]
        if state == "READY":
            glue.start_crawler(Name=name)
        else:
            log.info("Crawler %s is already in state %s; skipping start", name, state)
        while glue.get_crawler(Name=name)["Crawler"]["State"] == "RUNNING":
            time.sleep(15)
        log.info("Crawler completed: %s", name)

    log.info("Crawler setup complete; inspect the %s database in Athena.", database)


if __name__ == "__main__":
    main()
