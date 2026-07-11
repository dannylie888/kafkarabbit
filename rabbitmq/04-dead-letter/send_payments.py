"""Send 5 payments. Two of them are bad on purpose (2: negative amount, 4: not even JSON)."""
import json

import pika

from setup import declare

payments = [
    json.dumps({"id": 1, "amount": 25.00, "currency": "EUR"}),
    json.dumps({"id": 2, "amount": -50.00, "currency": "EUR"}),
    json.dumps({"id": 3, "amount": 9.99, "currency": "USD"}),
    "{id: 4, amount: oops",  # poison message: no worker can ever process this
    json.dumps({"id": 5, "amount": 120.00, "currency": "IDR"}),
]

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
declare(ch)

for body in payments:
    ch.basic_publish(
        exchange="",
        routing_key="payments",
        body=body.encode(),
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
    )
    print(f"sent {body}")

conn.close()
