import logging, json, os
from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO)

BOOTSTRAP_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
ORDER_PROCESSED_KAFKA_TOPIC = "order-processed"


consumer = KafkaConsumer(
    ORDER_PROCESSED_KAFKA_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVER
)

if __name__ == '__main__':
    total_orders_count: int = 0
    total_revenue: float = 0.0
    logging.info(f"Started order analystics...")

    while True:
        for message in consumer:
            logging.info("Updating order analytics...")

            consumed_message = json.loads(message.value.decode('utf-8'))
            total_cost = consumed_message.get("total_cost")
            total_revenue += total_cost
            total_orders_count +=1

            logging.info(f"Updated total orders count: {total_orders_count}")
            logging.info(f"Updated total revenue: {total_revenue:.2f}")
            