"""Receive only events whose routing key matches your pattern(s).
`*` = exactly one word, `#` = zero or more words.

    python receive_events.py "order.#"
    python receive_events.py "*.*.eu"
    python receive_events.py "*.failed.*" "user.#"     # several patterns -> several bindings
"""
import sys

import pika

patterns = sys.argv[1:] or ["#"]

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
ch.exchange_declare(exchange="events", exchange_type="topic")

queue = ch.queue_declare(queue="", exclusive=True).method.queue
for pattern in patterns:
    ch.queue_bind(exchange="events", queue=queue, routing_key=pattern)
label = " ".join(patterns)
print(f"[{label}] waiting. Ctrl+C to stop")


def handle(ch, method, properties, body):
    print(f"[{label}] {method.routing_key:<26} {body.decode()}")


ch.basic_consume(queue=queue, on_message_callback=handle, auto_ack=True)
try:
    ch.start_consuming()
except KeyboardInterrupt:
    pass
finally:
    if conn.is_open:
        conn.close()
