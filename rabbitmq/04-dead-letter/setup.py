"""Declare the payments queue and its dead-letter queue.

    python setup.py           # create (safe to run many times)
    python setup.py --reset   # delete both queues first (fixes PRECONDITION_FAILED)

       publish                          reject / expire (30s)
  ---------> [payments] ----------------------------------> (payments.dlx) --> [payments.dlq]
                 | ack
                 v
               gone
"""
import sys

import pika


def declare(ch):
    # The DLX is a normal exchange; fanout so the original routing key does not matter.
    ch.exchange_declare(exchange="payments.dlx", exchange_type="fanout", durable=True)
    ch.queue_declare(queue="payments.dlq", durable=True)
    ch.queue_bind(exchange="payments.dlx", queue="payments.dlq")
    ch.queue_declare(
        queue="payments",
        durable=True,
        arguments={
            "x-dead-letter-exchange": "payments.dlx",  # rejected/expired messages go here
            "x-message-ttl": 30000,                    # unprocessed for 30s -> expired
        },
    )


if __name__ == "__main__":
    conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    ch = conn.channel()
    if "--reset" in sys.argv:
        ch.queue_delete(queue="payments")
        ch.queue_delete(queue="payments.dlq")
        print("deleted payments and payments.dlq")
    declare(ch)
    print("ready: payments (TTL 30s, DLX payments.dlx) -> payments.dlq")
    conn.close()
