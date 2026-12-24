    
import json
import os
from kafka import KafkaProducer
import sys
from kafka.errors import KafkaError

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from common.logger import get_logger

log = get_logger("order-service")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").split(",")

TOPIC = "order-created"
log.info(f"Connecting to Kafka at {BOOTSTRAP}")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    acks="all",
    retries=5,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


log.info("Kafka producer ready")


def send_order_event(order: dict):
    try:
        future = producer.send(TOPIC, key=order["customerName"], value=order)
        metadata = future.get(timeout=10)
        log.info(
            f"Published orderId={order['orderId']} customer={order['customerName']} "
            f"-> partition={metadata.partition} offset={metadata.offset}"
        )
    except KafkaError as e:
        log.error(f"Failed to publish orderId={order['orderId']}: {e}")
        raise