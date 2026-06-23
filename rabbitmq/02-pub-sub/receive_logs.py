"""Subscribe to the 'logs' fanout exchange with a private, temporary queue.

    python receive_logs.py --name screen
"""
import argparse

import pika

p = argparse.ArgumentParser()
p.add_argument("--name", default="subscriber")
args = p.parse_args()

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
ch.exchange_declare(exchange="logs", exchange_type="fanout")

# queue="" -> RabbitMQ picks a name (amq.gen-...).
# exclusive=True -> the queue belongs to this connection and is deleted when we disconnect.
# So anything published while we are offline is simply not kept for us.
queue = ch.queue_declare(queue="", exclusive=True).method.queue
ch.queue_bind(exchange="logs", queue=queue)
print(f"[{args.name}] listening on queue {queue}. Ctrl+C to stop")


def handle(ch, method, properties, body):
    print(f"[{args.name}] {body.decode()}")


ch.basic_consume(queue=queue, on_message_callback=handle, auto_ack=True)
try:
    ch.start_consuming()
except KeyboardInterrupt:
    pass
finally:
    if conn.is_open:
        conn.close()
