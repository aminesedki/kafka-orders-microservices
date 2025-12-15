import os
import json
import time
import uuid
import logging
import random
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# =========================
# Kafka config
# =========================
BOOTSTRAP_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
ORDER_KAFKA_TOPIC = os.getenv("ORDER_KAFKA_TOPIC", "order-details")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=5,
)

# =========================
# Fake data generator
# =========================
fake = Faker()

def create_order():
    return {
        "order_id": str(uuid.uuid4()),
        "username": fake.user_name(),
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "email": fake.email(),
        "quantity": random.randint(1, 999),
        "price": round(random.uniform(10.5, 100.99), 2),
        "date_created": datetime.now(timezone.utc).isoformat(),
    }

# =========================
# Main loop (FOREVER)
# =========================
if __name__ == "__main__":
    logger.info("Starting infinite order producer...")

    try:
        while True:
            order = create_order()
            producer.send(ORDER_KAFKA_TOPIC, order)

            sleep_time = random.randint(5, 60)
            logger.info(
                "Order sent %s | sleeping %ds",
                order["order_id"],
                sleep_time,
            )

            time.sleep(sleep_time)

    except KeyboardInterrupt:
        logger.info("Stopping producer...")

    finally:
        producer.flush()
        producer.close()
        logger.info("Producer closed cleanly")
