from fastapi import FastAPI
from pydantic import BaseModel
from producer import send_order_event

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

    send_order_event(event)

    return {"message": "Order placed", "orderId": event["orderId"]}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="127.0.0.1", port=8082, reload=True)