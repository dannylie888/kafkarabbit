"""Take tasks from 'tasks' and 'work' on them (sleep 1s per dot).

    python worker.py                 # manual ack + prefetch 1 (the safe default)
    python worker.py --auto-ack      # message deleted on delivery -> lost if you crash
    python worker.py --no-prefetch   # broker pushes everything round-robin, ignores who is busy
"""
import argparse
import time

import pika

p = argparse.ArgumentParser()
p.add_argument("--auto-ack", action="store_true")
p.add_argument("--no-prefetch", action="store_true")
args = p.parse_args()

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
ch.queue_declare(queue="tasks", durable=True)

if not args.no_prefetch:
    # At most 1 unacked message per worker: a busy worker gets nothing new (fair dispatch).
    ch.basic_qos(prefetch_count=1)


def handle(ch, method, properties, body):
    task = body.decode()
    again = " (REDELIVERED)" if method.redelivered else ""
    print(f"working on {task!r}{again} ...", flush=True)
    time.sleep(task.count("."))
    print(f"   done {task!r}")
    if not args.auto_ack:
        # Only now may RabbitMQ delete the message. Crash before this line = it gets redelivered.
        ch.basic_ack(delivery_tag=method.delivery_tag)


ch.basic_consume(queue="tasks", on_message_callback=handle, auto_ack=args.auto_ack)
mode = "auto-ack" if args.auto_ack else "manual ack"
print(f"worker ready ({mode}, prefetch {'unlimited' if args.no_prefetch else 1}). Ctrl+C to stop")

try:
    ch.start_consuming()
except KeyboardInterrupt:
    pass
finally:
    if conn.is_open:
        conn.close()
