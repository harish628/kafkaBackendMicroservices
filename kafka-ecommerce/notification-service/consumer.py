import json
import os
from kafka import KafkaConsumer
import sys


sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from common.logger import get_logger

log = get_logger("notification-service")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").split(",")


consumer = KafkaConsumer(
    "order-created",
    bootstrap_servers=BOOTSTRAP,
    group_id="notification-group",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)


log.info(f"Started. Connected to {BOOTSTRAP}. Waiting for orders...")

for message in consumer:
    pos = f"[partition={message.partition} offset={message.offset}]"
    try:
        order = message.value
        log.info(
            f"{pos} Order confirmed. Notifying {order['customerName']} "
            f"for {order['quantity']} x {order['product']} (orderId={order['orderId']})"
        )
    except Exception as e:
        log.error(f"{pos} Failed to process message: {e}")