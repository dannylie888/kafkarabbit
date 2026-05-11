"""Send fake orders keyed by customer.

    python producer.py --count 10
    python producer.py --forever          # one order per second, Ctrl+C to stop
    python producer.py --no-key --count 20
"""
import argparse
import json
import random
import time
import uuid

from confluent_kafka import Producer

CUSTOMERS = ["alice", "bob", "carol", "dave", "erin"]

p = argparse.ArgumentParser()
p.add_argument("--count", type=int, default=10)
p.add_argument("--forever", action="store_true")
p.add_argument("--no-key", action="store_true", help="send without a key (random partition)")
p.add_argument("--topic", default="orders")
args = p.parse_args()

producer = Producer({"bootstrap.servers": "localhost:9092"})


def report(err, msg):
    # Called once Kafka confirms (or rejects) the write. Only now do we know partition + offset.
    if err:
        print(f"FAILED: {err}")
        return
    key = msg.key().decode() if msg.key() else "(none)"
    print(f"{key:>7} -> partition {msg.partition()} offset {msg.offset():<4} {msg.value().decode()}")


def make_order():
    customer = random.choice(CUSTOMERS)
    order = {
        "order_id": uuid.uuid4().hex[:8],
        "customer": customer,
        "amount": round(random.uniform(5, 200), 2),
        "ts": time.strftime("%H:%M:%S"),
    }
    return customer, order


sent = 0
try:
    while args.forever or sent < args.count:
        customer, order = make_order()
        producer.produce(
            args.topic,
            key=None if args.no_key else customer,  # same key -> same partition -> ordered per customer
            value=json.dumps(order),
            on_delivery=report,
        )
        producer.poll(0)  # fire delivery callbacks for finished sends
        sent += 1
        if args.forever:
            time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    # produce() is async: messages sit in a local buffer until flushed.
    left = producer.flush(10)
    if left:
        print(f"{left} message(s) were NOT delivered (is Kafka running?)")
