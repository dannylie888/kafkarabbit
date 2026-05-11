"""Create (or delete) a topic.

    python create_topic.py            # orders, 3 partitions
    python create_topic.py 6          # orders, 6 partitions
    python create_topic.py --delete   # start over
    python create_topic.py --topic payments
"""
import argparse

from confluent_kafka.admin import AdminClient, NewTopic

p = argparse.ArgumentParser()
p.add_argument("partitions", nargs="?", type=int, default=3)
p.add_argument("--topic", default="orders")
p.add_argument("--delete", action="store_true")
args = p.parse_args()

admin = AdminClient({"bootstrap.servers": "localhost:9092"})

if args.delete:
    futures = admin.delete_topics([args.topic])
    action = "deleted"
else:
    # replication_factor=1 because we only have one broker.
    # In production it is usually 3, so a broker can die without losing data.
    futures = admin.create_topics([NewTopic(args.topic, num_partitions=args.partitions, replication_factor=1)])
    action = f"created with {args.partitions} partitions"

for topic, f in futures.items():
    try:
        f.result()
        print(f"topic '{topic}' {action}")
    except Exception as e:
        print(f"topic '{topic}': {e}")
