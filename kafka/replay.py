"""Read one partition from any offset. Proves that consuming did not delete anything.

    python replay.py --partition 0 --offset 0
"""
import argparse

from confluent_kafka import Consumer, TopicPartition

p = argparse.ArgumentParser()
p.add_argument("--partition", type=int, default=0)
p.add_argument("--offset", type=int, default=0)
p.add_argument("--topic", default="orders")
args = p.parse_args()

# assign() instead of subscribe(): no group membership, no rebalance, no commits. We just read.
consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "replay-tool",
    "enable.auto.commit": False,
})

low, high = consumer.get_watermark_offsets(TopicPartition(args.topic, args.partition), timeout=10)
print(f"partition {args.partition} holds offsets {low}..{high - 1} ({high - low} messages)")

if args.offset >= high:
    print("nothing at or after that offset")
else:
    consumer.assign([TopicPartition(args.topic, args.partition, max(args.offset, low))])
    while True:
        msg = consumer.poll(5.0)
        if msg is None:
            break
        if msg.error():
            print(f"error: {msg.error()}")
            break
        print(f"offset {msg.offset():<4} key={msg.key().decode() if msg.key() else None} {msg.value().decode()}")
        if msg.offset() >= high - 1:
            break

consumer.close()
