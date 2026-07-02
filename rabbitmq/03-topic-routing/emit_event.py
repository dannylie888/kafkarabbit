"""Publish events to the topic exchange 'events'. Routing key = <entity>.<what>.<region>

    python emit_event.py
    python emit_event.py payment.failed.eu "card expired"
"""
import sys

import pika

if len(sys.argv) >= 2:
    events = [(sys.argv[1], " ".join(sys.argv[2:]) or "custom event")]
else:
    events = [
        ("order.created.eu", "order 1001 by alice"),
        ("order.created.us", "order 1002 by bob"),
        ("order.failed.us", "order 1003 out of stock"),
        ("payment.succeeded.eu", "payment for 1001"),
        ("payment.failed.asia", "card declined for 1004"),
        ("user.signup.eu", "new user erin"),
        ("order.shipped.eu.express", "order 1001 shipped (4 words!)"),
    ]

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
ch.exchange_declare(exchange="events", exchange_type="topic")

for key, text in events:
    ch.basic_publish(exchange="events", routing_key=key, body=text.encode())
    print(f"sent {key:<26} {text}")

conn.close()
