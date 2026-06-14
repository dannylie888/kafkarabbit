"""Put tasks on the durable 'tasks' queue. Each '.' in a task = 1 second of work.

    python send_task.py
    python send_task.py "big job........"
    python send_task.py "a........" b. c. d. e. f.
"""
import sys

import pika

tasks = sys.argv[1:] or ["resize image...", "send email.", "build report.....", "charge card..", "zip logs....", "ping."]

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
ch = conn.channel()

# durable=True: the queue itself survives a broker restart.
ch.queue_declare(queue="tasks", durable=True)

for task in tasks:
    # Default exchange "" routes straight to the queue named by routing_key.
    ch.basic_publish(
        exchange="",
        routing_key="tasks",
        body=task.encode(),
        # Persistent: the message is written to disk, so it also survives a restart.
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
    )
    print(f"sent {task!r}")

conn.close()
