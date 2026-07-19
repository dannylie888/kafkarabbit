# RabbitMQ hands-on

**Goal:** learn the core RabbitMQ building blocks by running them: queues, acks,
fair dispatch, exchanges (fanout and topic), and dead-letter queues.

## The mental model (read this first, 2 minutes)

```
producer ──► EXCHANGE ──(binding rules)──► QUEUE ──► consumer
```

* Producers never send to a queue directly. They send to an **exchange** with a **routing key**.
* The exchange copies the message to every queue whose **binding** matches.
  * `direct`: routing key must equal the binding key exactly.
  * `fanout`: ignore the key, copy to every bound queue (broadcast).
  * `topic`: pattern match, `*` = one word, `#` = zero or more words.
  * The *default exchange* `""` routes straight to the queue named by the routing key (lesson 01 uses it).
* A queue holds messages until a consumer **acks** them. After the ack, the message is **gone** (unlike Kafka).
* Several consumers on one queue = **competing consumers**: each message goes to one of them.

## Setup (once)

Open PowerShell in this folder (`rabbitmq`).

```powershell
# 1. Start RabbitMQ (Docker Desktop must be running)
docker compose up -d

# 2. Python virtual environment + client library
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

If PowerShell refuses to run `Activate.ps1`, run once:
`Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`

Wait about 15 seconds, then open **http://localhost:15672** (user `guest`, password `guest`).
Keep the UI open on the **Queues and Streams** tab during the lessons.

Every new terminal: `cd` into this folder, run `.venv\Scripts\Activate.ps1`, then `cd` into the lesson folder.

## Lessons

| Folder | Pattern | You learn |
|---|---|---|
| `01-work-queue/` | Task queue | acks, redelivery, prefetch, durable queues and persistent messages |
| `02-pub-sub/` | Broadcast | fanout exchange, temporary exclusive queues |
| `03-topic-routing/` | Selective subscribe | topic exchange, `*` and `#` patterns |
| `04-dead-letter/` | Failure handling | reject, poison messages, dead-letter exchange, message TTL |

### 01: work queue (background jobs)

```powershell
cd 01-work-queue
```

Terminal 1: `python worker.py`
Terminal 2: `python worker.py`
Terminal 3: `python send_task.py`

**Observe:**
* Tasks are split between the two workers. Each task runs once.
* Because of `prefetch_count=1`, a busy worker is not given new tasks; the free one takes them (**fair dispatch**).
* In the UI, `tasks` shows *Ready* (waiting) and *Unacked* (being worked on).

**Break it on purpose:**
1. Send a long task: `python send_task.py "big job........"` and press Ctrl+C on the worker that picked it up while it is running. The other worker gets it, marked `(REDELIVERED)`. No ack, no loss.
2. Repeat with both workers started as `python worker.py --auto-ack`. Kill the busy one. The task is **lost**: the broker deleted it as soon as it was delivered.
3. Start workers with `--no-prefetch` and send `python send_task.py "a........" b. c. d. e. f.`. Watch the uneven split: RabbitMQ deals messages round-robin without caring who is busy.
4. Stop all workers, send tasks, then `docker compose restart rabbitmq`. Start a worker: tasks survived, thanks to `durable=True` + persistent messages.

### 02: publish/subscribe (everyone gets a copy)

```powershell
cd 02-pub-sub
```

Terminal 1: `python receive_logs.py --name screen`
Terminal 2: `python receive_logs.py --name file`
Terminal 3: `python emit_log.py`

**Observe:**
* Both subscribers print every line.
* Each subscriber has its own auto-named queue (`amq.gen-...`). Look at the **Exchanges** tab, `logs`, Bindings.
* Stop a subscriber: its queue disappears (`exclusive=True`). Messages sent while it was away are **not** kept for it. Compare with Kafka, where a group can come back and catch up.

### 03: topic routing (subscribe to what you care about)

```powershell
cd 03-topic-routing
```

Run several receivers with different patterns:

```powershell
python receive_events.py "order.#"
python receive_events.py "*.*.eu"
python receive_events.py "*.failed.*"
python receive_events.py "#"
```

Then `python emit_event.py`.

**Observe:** each receiver gets only matching events. Try predicting before you run.
Send your own: `python emit_event.py payment.failed.eu "card expired"`. Who receives it?

### 04: dead-letter queue (what to do with bad messages)

```powershell
cd 04-dead-letter
python setup.py
python send_payments.py
python worker.py          # Ctrl+C after it finishes
python read_dlq.py
```

**Observe:**
* Valid payments are acked. Invalid ones are `nack`ed with `requeue=False`, so RabbitMQ moves them to `payments.dlq`.
* `read_dlq.py` shows the `x-death` header: the reason (`rejected`) and the original queue.
* **TTL:** run `python send_payments.py` with no worker running and wait 30 seconds. All 5 move to the DLQ with reason `expired`.
* Think: what would `requeue=True` do with payment 4? (It would bounce back forever: a **poison message**.)

## Exercises

1. **Direct exchange:** write `emit_severity.py` and `receive_severity.py` using a `direct` exchange where routing keys are `info`, `warning`, `error`. Run one receiver for `error` only and one for all three.
2. **Retry with delay:** instead of dead-lettering immediately, retry a failed payment 3 times with a 5 second pause. Hint: a `payments.retry` queue with `x-message-ttl: 5000` whose dead-letter exchange points back at `payments`. Count retries with the `x-death` header.
3. **Competing consumers vs fanout:** make a design that sends every order to *both* billing and shipping, but where billing has 3 workers sharing the load. (One fanout exchange, two named durable queues.)
4. **Publisher confirms:** in `send_task.py` call `ch.confirm_delivery()` after creating the channel. What changes, and why would you want this in production?
5. **RPC:** read the RabbitMQ tutorial 6 idea (reply_to + correlation_id) and build a client that asks a worker to compute a Fibonacci number and waits for the answer.
6. Design question: an email-sending service must never send the same email twice, even if a worker crashes after sending but before acking. What can the worker do? (Idempotency key.)

## Clean up

```powershell
docker compose down       # stop
docker compose down -v    # also delete stored queues and messages
```

## Troubleshooting

* **`IncompatibleProtocolError` / `Connection reset` right after start:** RabbitMQ is still booting. Wait 10 seconds and retry. `docker compose ps` should show `healthy`.
* **`PRECONDITION_FAILED - inequivalent arg`:** a queue already exists with different settings. In lesson 04 use `python setup.py --reset`, or delete the queue in the UI.
* **Port 5672 or 15672 in use:** change the left-hand port in `docker-compose.yml`.
