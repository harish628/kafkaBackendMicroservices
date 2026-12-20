import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

TOPIC = "order-created"


def send_order_event(order: dict):
    producer.send(TOPIC, order)
    producer.flush()
    print(f"Published to Kafka: {order}")