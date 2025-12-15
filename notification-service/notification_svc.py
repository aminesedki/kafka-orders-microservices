import os, logging, json
from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO)

BOOTSTRAP_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
ORDER_PROCESSED_KAFKA_TOPIC = "order-processed"


consumer = KafkaConsumer(
    ORDER_PROCESSED_KAFKA_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVER
)

if __name__ == '__main__':
    emails_sent = set()
    logging.info(f"Started sending out emails...")
    while True:
        for message in consumer:
            consumed_message = json.loads(message.value.decode('utf-8'))
            customer_email = consumed_message.get("email")
            logging.info(f"Sending email to: {customer_email}")
            emails_sent.add(customer_email)
            logging.info(f"Number of emails sent so far: {len(emails_sent)}")
            