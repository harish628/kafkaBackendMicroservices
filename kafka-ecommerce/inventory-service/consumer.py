import json
import os
from kafka import KafkaConsumer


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


print("Inventory Service started. Waiting for orders...")

try:
    for message in consumer:
        order = message.value
        product = order["product"]
        qty = order["quantity"]

        if product in stock:
            stock[product] -= qty
            print(f"[partition {message.partition}, offset {message.offset}] "
                f"Stock reduced! {qty} x {product} (Order ID: {order['orderId']}). "
                f"Remaining {product}: {stock[product]}")
        else:
            print(f"[partition {message.partition}, offset {message.offset}] "
                f"Unknown product '{product}' (Order ID: {order['orderId']}). Skipping.")    
    
except Exception as e:
    print(f"Processing failed: {e}")
    
    





