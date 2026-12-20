    
import json
import os
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").split(",")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    acks="all",
    retries=5,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

TOPIC = "order-created"


def send_order_event(order: dict):
    future = producer.send(TOPIC, key=order["customerName"], value=order)
    metadata = future.get(timeout=10)
    print(f"Published to partition {metadata.partition}, offset {metadata.offset}: {order}")