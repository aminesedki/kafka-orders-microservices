import os, logging, json
from kafka import KafkaProducer, KafkaConsumer

logging.basicConfig(level=logging.INFO)

BOOTSTRAP_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
ORDER_KAFKA_TOPIC = "order-details"
ORDER_PROCESSED_KAFKA_TOPIC = "order-processed"

consumer = KafkaConsumer(
    ORDER_KAFKA_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVER
)
producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVER)


if __name__ == '__main__':
    logging.info("Started processing transactions...")
    while True:
        for message in consumer:
            consumed_message = json.loads(message.value.decode('utf-8'))
            username = consumed_message.get("username")
            qty = consumed_message.get("quantity")
            price = consumed_message.get("price")
            total_cost = round(float(qty*price), 2)

            data = {
                "username": username,
                "order_id": consumed_message.get("order_id"),
                "email": consumed_message.get("email"),
                "total_cost": total_cost
            }
            logging.info(f"Successful transactions sent...{data}")
            
            # send message to processed orders topic
            producer.send(ORDER_PROCESSED_KAFKA_TOPIC, json.dumps(data).encode('utf-8'))


