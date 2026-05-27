# Kafka hands-on

**Goal:** see with your own eyes how Kafka stores messages in a log, how keys pick
partitions, and how consumer groups split work and survive crashes.

**Scenario:** an online shop publishes `orders`. A *billing* service and an
*analytics* service both need every order.

## The mental model (read this first, 2 minutes)

```
                 topic "orders"
producer ──►  partition 0: [m0][m1][m2][m3] ...  ◄── consumer A (group billing)
  key=alice   partition 1: [m0][m1] ...          ◄── consumer B (group billing)
  key=bob     partition 2: [m0][m1][m2] ...      ◄── consumer B (group billing)
                                                  ◄── consumer X (group analytics) reads ALL 3
```

* A **topic** is split into **partitions**. Each partition is an append-only log.
* Every message gets an **offset** (its position) inside its partition.
* The **key** decides the partition (`hash(key) % partitions`). Same key, same partition, so order is kept *per key*.
* Reading does **not** delete. Messages stay until the retention time (7 days by default).
* A **consumer group** is a team. Each partition goes to exactly one member, so the most useful members = number of partitions.
* Different groups are independent. Each one gets every message and keeps its own offsets.

## Setup (once)

Open PowerShell in this folder (`kafka`).

```powershell
# 1. Start Kafka + the web UI (Docker Desktop must be running)
docker compose up -d

# 2. Create a Python virtual environment and install the client
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

If PowerShell refuses to run `Activate.ps1`, run this once:
`Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`

Wait about 20 seconds after `docker compose up`, then open **http://localhost:8080** (Kafka UI).

Every new terminal needs `.venv\Scripts\Activate.ps1` again before running the scripts.

## Files

| File | What it does |
|---|---|
| `docker-compose.yml` | One Kafka broker (KRaft mode, no ZooKeeper) on `localhost:9092`, plus Kafka UI on port 8080 |
| `create_topic.py` | Creates `orders` with 3 partitions (or `--delete` to start over) |
| `producer.py` | Sends fake orders, keyed by customer, and prints which partition and offset each one got |
| `consumer.py` | Joins a consumer group and prints each order plus its partition and offset |
| `replay.py` | Reads one partition from any offset, to prove messages are still there |

## Lessons

### Lesson 1: produce and look inside

```powershell
python create_topic.py
python producer.py --count 10
```

**Observe:**
* Each line shows `key -> partition N offset M`. The same customer always goes to the same partition.
* Offsets count up *per partition*, not globally.
* With 5 customers and 3 partitions, the split is often uneven (one partition can get most of the traffic). This is a **hot partition**, a real problem in production.
* In Kafka UI, open Topics, then `orders`, then Messages, and see them there.

### Lesson 2: consume, and messages are not deleted

```powershell
python consumer.py --group billing --from-beginning
```

Stop with Ctrl+C. Run the same command again.

**Observe:** the second time it prints nothing old. The group *billing* saved its offset
("committed"), so it resumes where it left off. `--from-beginning` only matters
for a group that has never committed.

Now prove the data is still there:

```powershell
python replay.py --partition 0 --offset 0
```

### Lesson 3: two groups = everyone gets everything (pub/sub)

Terminal 1: `python consumer.py --group billing`
Terminal 2: `python consumer.py --group analytics`
Terminal 3: `python producer.py --count 5`

**Observe:** both terminals print all 5 orders.

### Lesson 4: one group, several consumers = work is split (scaling)

Terminal 1: `python consumer.py --group billing`
Terminal 2: `python consumer.py --group billing`
Terminal 3: `python producer.py --forever`

**Observe:**
* When the 2nd consumer joins you see `REVOKED` then `ASSIGNED` in the first: a **rebalance**.
* Each consumer now owns different partitions, and each order is printed only once across both.
* Start a 3rd and a 4th consumer. With 3 partitions, the 4th gets **nothing**: it sits idle.
* Ctrl+C one consumer. Its partitions move to the others within a few seconds (fault tolerance).

### Lesson 5: lag (consumer slower than producer)

Terminal 1: `python consumer.py --group slowpoke --slow`
Terminal 2: `python producer.py --count 50`

**Observe:** in Kafka UI, open Consumers, then `slowpoke`. **Lag** is how many messages
are waiting. This is the number teams alert on in production.

### Lesson 6: commit after processing (at-least-once)

```powershell
python consumer.py --group careful --manual-commit --slow --from-beginning
```

Press Ctrl+C in the middle, then start it again.

**Observe:** it resumes right after the last message it fully processed.
Now think: with auto commit, Kafka commits on a timer. What happens to a message
that was committed but your code crashed before finishing it? (It is lost.)
And with manual commit, if the crash happens *after* processing but *before* commit? (It is processed twice.)
That is why consumers should be **idempotent**.

## Exercises

1. Delete and recreate the topic with 6 partitions (`python create_topic.py --delete`, then `python create_topic.py 6`). Rerun Lesson 4 with 6 consumers.
2. Send with `python producer.py --no-key --count 20`. How are messages spread now? What ordering guarantee did you lose?
3. Make `consumer.py` skip duplicates: remember `order_id`s it has seen (a Python `set` is fine for now).
4. Add a second topic `payments` and a script that reads `orders` and writes a `payments` event for each one (a tiny stream-processing pipeline).
5. Stop Kafka (`docker compose stop kafka`) while the producer runs with `--forever`. What does the producer do? Start Kafka again. Were messages lost?
6. Design question: you need "all events for one user processed in order", and 1 million users. How many partitions, and what key?

## Kafka vs RabbitMQ (come back after both)

| | Kafka | RabbitMQ |
|---|---|---|
| Storage | Log, messages kept after reading | Queue, message removed once acked |
| Replay old messages | Yes, rewind the offset | No (once consumed, gone) |
| Routing | By topic and key only | Rich routing with exchanges (direct, topic, fanout, headers) |
| Scaling consumers | Up to the number of partitions | Add workers freely on one queue |
| Ordering | Per partition | Per queue (with one consumer) |
| Typical use | Event streaming, logs, analytics, event sourcing, high throughput | Task queues, RPC, complex routing, per-message work |

## Clean up

```powershell
docker compose down       # stop, keep nothing running
docker compose down -v    # also wipe all stored data
```

## Troubleshooting

* **`Connection refused` spam:** Kafka is not up yet, or Docker Desktop is not running. Check `docker compose ps` (should say healthy).
* **`Coordinator load in progress` warning** on the first run: harmless, Kafka is still starting.
* **Port 9092 or 8080 already in use:** change the left side of the port in `docker-compose.yml` (for example `"8081:8080"`).
