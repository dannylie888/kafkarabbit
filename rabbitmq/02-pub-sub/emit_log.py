"""Broadcast log lines through the fanout exchange 'logs'.

    python emit_log.py
    python emit_log.py "disk almost full"
"""
import sys
import time

import pika

lines = sys.argv[1:] or ["app started", "user alice logged in", "cache miss on /home", "payment ok", "app stopping"]

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
ch = conn.channel()

# fanout: ignore the routing key, copy to every bound queue.
ch.exchange_declare(exchange="logs", exchange_type="fanout")

for line in lines:
    msg = f"{time.strftime('%H:%M:%S')} {line}"
    ch.basic_publish(exchange="logs", routing_key="", body=msg.encode())
    print(f"emitted {msg!r}")

conn.close()
