"""Drain payments.dlq and show WHY each message ended up there (the x-death header)."""
import pika

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
ch = conn.channel()

count = 0
while True:
    method, properties, body = ch.basic_get(queue="payments.dlq", auto_ack=False)
    if method is None:
        break
    count += 1
    deaths = (properties.headers or {}).get("x-death", [])
    print(f"\n{body.decode()}")
    for d in deaths:
        print(f"   reason={d['reason']}  from queue={d['queue']}  times={d['count']}")
    # ponytail: we ack = remove from the DLQ. In real life you would fix + re-publish, or alert a human.
    ch.basic_ack(delivery_tag=method.delivery_tag)

print(f"\n{count} message(s) read from payments.dlq (now empty)")
conn.close()
