import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "order-created",
    bootstrap_servers="localhost:9092",
    group_id="notification-group",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print("Notification Service started. Waiting for orders...")

try:

    for message in consumer:
        order = message.value
        print(f"Order confirmed! Sending notification to {order['customerName']} "
            f"for {order['quantity']} x {order['product']} (Order ID: {order['orderId']})")

    consumer.commit()
    
except Exception as e:
    print(f"Processing failed: {e}")