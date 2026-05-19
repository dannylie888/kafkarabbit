"""Join a consumer group and print orders.

    python consumer.py --group billing
    python consumer.py --group billing --from-beginning
    python consumer.py --group slowpoke --slow
    python consumer.py --group careful --manual-commit --slow --from-beginning
"""
import argparse
import json
import time

from confluent_kafka import Consumer

p = argparse.ArgumentParser()
p.add_argument("--group", required=True)
p.add_argument("--topic", default="orders")
p.add_argument("--from-beginning", action="store_true",
               help="only matters for a group that has never committed an offset")
p.add_argument("--slow", action="store_true", help="take 2 seconds per message")
p.add_argument("--manual-commit", action="store_true", help="commit only after a message is fully processed")
args = p.parse_args()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": args.group,
    "auto.offset.reset": "earliest" if args.from_beginning else "latest",
    # Auto commit = offsets are committed on a timer (every 5s), whether you finished the work or not.
    "enable.auto.commit": not args.manual_commit,
    # A consumer that dies without close() (closed window, crash) is kicked out of the group after
    # this long; until then the group cannot finish a rebalance. Default is 45s, 10s is nicer for lessons.
    "session.timeout.ms": 10000,
})


def on_assign(c, partitions):
    print(f"ASSIGNED partitions {[tp.partition for tp in partitions]}")


def on_revoke(c, partitions):
    print(f"REVOKED  partitions {[tp.partition for tp in partitions]}")


consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)
print(f"group '{args.group}' waiting for messages on '{args.topic}' (Ctrl+C to stop)")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"error: {msg.error()}")
            continue

        order = json.loads(msg.value())
        print(f"p{msg.partition()} offset {msg.offset():<4} {order['customer']:>6} "
              f"{order['order_id']} ${order['amount']}")

        if args.slow:
            time.sleep(2)  # pretend to do real work

        if args.manual_commit:
            consumer.commit(message=msg, asynchronous=False)
            print(f"   committed p{msg.partition()} up to offset {msg.offset()}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()  # leave the group cleanly -> fast rebalance for the others
