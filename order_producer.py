"""
order_producer.py
-----------------
Simulates real-time e-commerce order events and publishes them to a Kafka topic.
Connects to: Amazon MSK (or local Kafka)
Publishes to: Kafka topic  →  'orders-raw'
"""

import json
import random
import time
import logging
import yaml
from kafka import KafkaProducer
from kafka.errors import KafkaError
from datetime import datetime

# ── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s — %(message)s"
)
log = logging.getLogger(__name__)

# ── Load config ───────────────────────────────────────────────────────────────
with open("C:\\Users\\naray\\OneDrive\\Desktop\\ETL_prject\\aws\\config.yaml", "r") as f:
    cfg = yaml.safe_load(f)

BROKER      = cfg["kafka"]["broker"]
TOPIC       = cfg["kafka"]["topic_raw"]
INTERVAL_S  = cfg["producer"]["interval_seconds"]
BATCH_SIZE  = cfg["producer"]["batch_size"]

# ── Sample data ───────────────────────────────────────────────────────────────
PRODUCTS = {
    "laptop":   {"category": "electronics", "price_range": (400, 1500)},
    "phone":    {"category": "electronics", "price_range": (200, 1200)},
    "tablet":   {"category": "electronics", "price_range": (150, 800)},
    "headphones":{"category": "accessories","price_range": (20, 300)},
    "charger":  {"category": "accessories", "price_range": (10, 80)},
    "t-shirt":  {"category": "clothing",    "price_range": (10, 60)},
    "jeans":    {"category": "clothing",    "price_range": (30, 120)},
    "shoes":    {"category": "footwear",    "price_range": (40, 250)},
    "watch":    {"category": "accessories", "price_range": (50, 500)},
    "book":     {"category": "education",   "price_range": (5, 50)},
}
STATUSES   = ["placed", "confirmed", "shipped", "delivered", "cancelled"]
CITIES     = ["Mumbai", "Delhi", "Bangalore", "Hyderabad", "Chennai", "Pune"]
PAYMENT    = ["credit_card", "debit_card", "upi", "netbanking", "cod"]


def generate_order(order_id: int) -> dict:
    """Generate a single synthetic order event."""
    product_name = random.choice(list(PRODUCTS.keys()))
    product_meta = PRODUCTS[product_name]
    low, high    = product_meta["price_range"]
    quantity     = random.randint(1, 4)
    unit_price   = round(random.uniform(low, high), 2)

    # Inject ~5% bad records to test data quality layer
    if random.random() < 0.05:
        return {
            "order_id":       None,           # bad record — missing key
            "user_id":        random.randint(1, 10000),
            "product":        product_name,
            "category":       product_meta["category"],
            "quantity":       quantity,
            "unit_price":     unit_price,
            "total_amount":   round(unit_price * quantity, 2),
            "status":         random.choice(STATUSES),
            "city":           random.choice(CITIES),
            "payment_method": random.choice(PAYMENT),
            "event_timestamp": datetime.utcnow().isoformat(),
        }

    return {
        "order_id":        order_id,
        "user_id":         random.randint(1, 10000),
        "product":         product_name,
        "category":        product_meta["category"],
        "quantity":        quantity,
        "unit_price":      unit_price,
        "total_amount":    round(unit_price * quantity, 2),
        "status":          random.choice(STATUSES),
        "city":            random.choice(CITIES),
        "payment_method":  random.choice(PAYMENT),
        "event_timestamp": datetime.utcnow().isoformat(),
    }


def on_success(metadata):
    log.info(f"Sent → topic={metadata.topic} partition={metadata.partition} offset={metadata.offset}")


def on_error(e):
    log.error(f"Failed to send message: {e}")

def main():
    producer = KafkaProducer(
        bootstrap_servers=BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5,
        acks="all",                          # wait for all replicas
        compression_type="gzip",
    )

    log.info(f"Producer started → broker={BROKER} | topic={TOPIC}")
    order_id = 100000

    try:
        while True:
            for _ in range(BATCH_SIZE):
                order  = generate_order(order_id)
                future = producer.send(TOPIC, value=order)
                future.add_callback(on_success)
                future.add_errback(on_error)
                order_id += 1

            producer.flush()
            log.info(f"Batch of {BATCH_SIZE} events flushed. Next order_id={order_id}")
            time.sleep(INTERVAL_S)

    except KeyboardInterrupt:
        log.info("Producer stopped by user.")
    finally:
        producer.close()
        log.info("Kafka producer closed.")


if __name__ == "__main__":
    main()
