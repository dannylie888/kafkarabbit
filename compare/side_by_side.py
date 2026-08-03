"""Same experiment on Kafka and RabbitMQ, results printed side by side.
Needs BOTH stacks running (docker compose up -d in kafka/ and in rabbitmq/).

    python side_by_side.py
"""
import json
import time
import uuid

import pika
from confluent_kafka import Consumer, Producer

RUN = uuid.uuid4().hex[:6]  # tag this run so old messages from earlier runs are ignored
N = 3
TOPIC = "compare"


# ---------- Kafka helpers ----------
def kafka_send():
    p = Producer({"bootstrap.servers": "localhost:9092"})
    for n in range(N):
        p.produce(TOPIC, key=f"k{n}", value=json.dumps({"run": RUN, "n": n}))
    p.flush(15)


def kafka_read(group, timeout):
    c = Consumer({"bootstrap.servers": "localhost:9092", "group.id": group, "auto.offset.reset": "earliest"})
    c.subscribe([TOPIC])
    got, end = [], time.time() + timeout
    while time.time() < end and len(got) < N:
        m = c.poll(0.5)
        if m and not m.error() and json.loads(m.value())["run"] == RUN:
            got.append(json.loads(m.value())["n"])
    c.close()  # commits the offsets of what we read
    return sorted(got)


# ---------- RabbitMQ helpers ----------
def rabbit():
    return pika.BlockingConnection(pika.ConnectionParameters("localhost")).channel()


def drain(ch, queue):
    got = []
    while True:
        method, _, body = ch.basic_get(queue=queue, auto_ack=True)
        if method is None:
            return got
        got.append(json.loads(body)["n"])


def row(question, kafka, rabbitmq):
    print(f"{question:<44} | Kafka: {str(kafka):<10} | RabbitMQ: {rabbitmq}")


print(f"run {RUN}\n")

# ---------- Experiment 1: subscriber that shows up LATE ----------
# Kafka: the log keeps messages, so a brand-new group can start from offset 0.
kafka_send()
k_late = kafka_read(f"late-{RUN}", timeout=20)

# RabbitMQ: publish to a fanout exchange with nobody bound yet -> message is dropped.
ch = rabbit()
ch.exchange_declare(exchange="compare.fanout", exchange_type="fanout")
for n in range(N):
    ch.basic_publish(exchange="compare.fanout", routing_key="", body=json.dumps({"run": RUN, "n": n}))
q = ch.queue_declare(queue="", exclusive=True).method.queue
ch.queue_bind(exchange="compare.fanout", queue=q)
r_late = drain(ch, q)

row("1. new subscriber AFTER messages were sent", k_late, r_late)

# ---------- Experiment 2: read the same messages twice ----------
# Kafka: same group again -> nothing (offsets committed). Different group -> everything again.
k_again_same = kafka_read(f"late-{RUN}", timeout=8)
k_again_other = kafka_read(f"other-{RUN}", timeout=20)

# RabbitMQ: a work queue. Once consumed + acked, the message is gone for everyone.
ch.queue_declare(queue="compare.work")
ch.queue_purge(queue="compare.work")
for n in range(N):
    ch.basic_publish(exchange="", routing_key="compare.work", body=json.dumps({"run": RUN, "n": n}))
r_first = drain(ch, "compare.work")
r_second = drain(ch, "compare.work")

row("2a. first read", k_late, r_first)
row("2b. same reader reads again", k_again_same, r_second)
row("2c. a NEW reader wants the same messages", k_again_other, "impossible (already deleted)")

ch.connection.close()

print("""
Takeaway:
  Kafka    = a log. Reading moves YOUR offset; data stays until retention. Replay is free.
  RabbitMQ = a mailbox. A message is delivered, acked, deleted. If nobody's queue
             was bound when it arrived, it never existed for them.""")
