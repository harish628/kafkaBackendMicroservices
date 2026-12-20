import json
import os
from kafka import KafkaConsumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").split(",")


consumer = KafkaConsumer(
    "order-created",
    bootstrap_servers=BOOTSTRAP,
    group_id="notification-group",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)


print("Notification Service started. Waiting for orders...")

try:

    for message in consumer:
        order = message.value
        print(f"[partition {message.partition}, offset {message.offset}] "
            f"Order confirmed! Notifying {order['customerName']} "
            f"for {order['quantity']} x {order['product']} (Order ID: {order['orderId']})")

    consumer.commit()
    
except Exception as e:
    print(f"Processing failed: {e}")
    
    
