"""Simulate e-commerce orders and publish them to a Kafka topic."""

import json
import logging
import random
import time
from datetime import datetime, timezone
from pathlib import Path

import yaml
from kafka import KafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s — %(message)s",
)
log = logging.getLogger(__name__)
CONFIG_PATH = Path(__file__).with_name("config.yaml")

PRODUCTS = {
    "laptop": {"category": "electronics", "price_range": (400, 1500)},
    "phone": {"category": "electronics", "price_range": (200, 1200)},
    "tablet": {"category": "electronics", "price_range": (150, 800)},
    "headphones": {"category": "accessories", "price_range": (20, 300)},
    "charger": {"category": "accessories", "price_range": (10, 80)},
    "t-shirt": {"category": "clothing", "price_range": (10, 60)},
    "jeans": {"category": "clothing", "price_range": (30, 120)},
    "shoes": {"category": "footwear", "price_range": (40, 250)},
    "watch": {"category": "accessories", "price_range": (50, 500)},
    "book": {"category": "education", "price_range": (5, 50)},
}
STATUSES = ["placed", "confirmed", "shipped", "delivered", "cancelled"]
CITIES = ["Mumbai", "Delhi", "Bangalore", "Hyderabad", "Chennai", "Pune"]
PAYMENT_METHODS = ["credit_card", "debit_card", "upi", "netbanking", "cod"]


def generate_order(order_id: int) -> dict:
    """Generate one synthetic order, injecting occasional invalid records."""
    product_name = random.choice(list(PRODUCTS))
    product = PRODUCTS[product_name]
    quantity = random.randint(1, 4)
    unit_price = round(random.uniform(*product["price_range"]), 2)
    # Deliberately inject invalid data to exercise the Silver quality checks.
    invalid_order = random.random() < 0.05
    return {
        "order_id": None if invalid_order else order_id,
        "user_id": random.randint(1, 10000),
        "product": product_name,
        "category": product["category"],
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": round(unit_price * quantity, 2),
        "status": random.choice(STATUSES),
        "city": random.choice(CITIES),
        "payment_method": random.choice(PAYMENT_METHODS),
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    """Load local configuration and continuously publish order batches."""
    with CONFIG_PATH.open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    broker = config["kafka"]["broker"]
    topic = config["kafka"]["topic_raw"]
    interval_seconds = config["producer"]["interval_seconds"]
    batch_size = config["producer"]["batch_size"]

    producer = KafkaProducer(
        bootstrap_servers=broker,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        retries=5,
        acks="all",
        compression_type="gzip",
    )
    log.info("Producer started → broker=%s | topic=%s", broker, topic)
    order_id = 100000
    try:
        while True:
            for _ in range(batch_size):
                producer.send(topic, value=generate_order(order_id))
                order_id += 1
            producer.flush()
            log.info("Batch of %s events flushed; next order_id=%s", batch_size, order_id)
            time.sleep(interval_seconds)
    except KeyboardInterrupt:
        log.info("Producer stopped by user.")
    finally:
        producer.close()
        log.info("Kafka producer closed.")


if __name__ == "__main__":
    main()
