"""Process payments. Valid -> ack. Invalid -> nack(requeue=False) -> dead-letter queue."""
import json
import time

import pika

from setup import declare

CURRENCIES = {"EUR", "USD", "IDR"}


def validate(body):
    """Return the payment dict, or raise ValueError with a reason."""
    try:
        payment = json.loads(body)
    except json.JSONDecodeError:
        raise ValueError("not valid JSON")
    if payment.get("amount", 0) <= 0:
        raise ValueError("amount must be positive")
    if payment.get("currency") not in CURRENCIES:
        raise ValueError("unknown currency")
    return payment


def handle(ch, method, properties, body):
    try:
        payment = validate(body)
    except ValueError as e:
        print(f"REJECT {body.decode()!r}: {e}")
        # requeue=False -> RabbitMQ sends it to the DLX instead of back into 'payments'.
        # requeue=True would put it back at the head of the queue -> infinite loop (poison message).
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return
    time.sleep(0.5)  # pretend to call the bank
    print(f"OK     payment {payment['id']}: {payment['amount']} {payment['currency']}")
    ch.basic_ack(delivery_tag=method.delivery_tag)


if __name__ == "__main__":
    assert validate('{"id":1,"amount":5,"currency":"EUR"}')["id"] == 1
    for bad in ['{"amount":-1,"currency":"EUR"}', '{"amount":1,"currency":"XXX"}', "nope"]:
        try:
            validate(bad)
            raise AssertionError(f"accepted bad payment {bad}")
        except ValueError:
            pass

    conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
    ch = conn.channel()
    declare(ch)
    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(queue="payments", on_message_callback=handle)
    print("payment worker ready. Ctrl+C to stop")
    try:
        ch.start_consuming()
    except KeyboardInterrupt:
        pass
    finally:
        if conn.is_open:
            conn.close()
