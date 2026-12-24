import json
import os
from kafka import KafkaConsumer
import sys

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from common.logger import get_logger

log = get_logger("inventory-service")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").split(",")
# Simple in-memory stock (no database)

stock = {
    "Laptop": 10,
    "Phone": 20,
    "Biryani": 50,
    "choley": 50,
} 

consumer = KafkaConsumer(
    "order-created",
    bootstrap_servers=BOOTSTRAP,
    group_id="inventory-group",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)


log.info(f"Started. Connected to {BOOTSTRAP}. Waiting for orders...")

try:
    for message in consumer:
        pos = f"[partition={message.partition} offset={message.offset}]"
        order = message.value
        product = order["product"]
        qty = order["quantity"]

        if product not in stock:
            log.warning(f"{pos} Unknown product '{product}' (orderId={order['orderId']}). Skipping.")
        elif stock[product] < qty:
            log.warning(
                f"{pos} Insufficient stock for {product}: have {stock[product]}, "
                f"need {qty} (orderId={order['orderId']})"
            )
        else:
            stock[product] -= qty
            log.info(
                f"{pos} Stock reduced: {qty} x {product} (orderId={order['orderId']}). "
                f"Remaining {product}: {stock[product]}"
            )
    
except Exception as e:
        log.error(f"{pos} Failed to process message: {e}")    
    





