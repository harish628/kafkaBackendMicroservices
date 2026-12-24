from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from producer import send_order_event
import os
import sys

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from common.logger import get_logger

log = get_logger("order-service")
app = FastAPI()

order_counter = 100


class Order(BaseModel):
    customerName: str
    product: str
    quantity: int
    price: int


@app.post("/orders")
def create_order(order: Order):
    global order_counter
    order_counter += 1

    event = {
        "orderId": str(order_counter),
        "customerName": order.customerName,
        "product": order.product,
        "quantity": order.quantity,
        "price": order.price,
    }

    log.info(f"Order received: {event}")

    try:
        send_order_event(event)
    except Exception:
        raise HTTPException(status_code=503, detail="Could not publish order to Kafka")

    return {"message": "Order placed", "orderId": event["orderId"]}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8082)