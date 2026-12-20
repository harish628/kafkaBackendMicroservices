import json
from kafka import KafkaConsumer

# Simple in-memory stock (no database)
stock = {
    "Laptop": 10,
    "Phone": 20,
    "Biryani": 50,
    "choley": 50,
} 

consumer = KafkaConsumer(
    "order-created",
    bootstrap_servers="localhost:9092",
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
            print(f"Stock reduced! {qty} x {product} (Order ID: {order['orderId']}). "
                f"Remaining {product}: {stock[product]}")
        else:
            print(f"Unknown product '{product}' (Order ID: {order['orderId']}). Skipping.")
        
        consumer.commit()
        
    
except Exception as e:
    print(f"Processing failed: {e}")