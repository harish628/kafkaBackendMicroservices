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

try:

    for message in consumer:
        order = message.value
        log.info(
            f"[partition={message.partition} offset={message.offset}] "
            f"Order confirmed. Notifying {order['customerName']} "
            f"for {order['quantity']} x {order['product']} (orderId={order['orderId']})"
        )

    consumer.commit()
    
except Exception as e:
    log.error(
            f"[partition={message.partition} offset={message.offset}] "
            f"Failed to process message: {e}"
        )
    
