# Kafka vs RabbitMQ — hands-on

Tiga lab, urutannya:

| # | Folder | Isi | Waktu |
|---|---|---|---|
| 1 | [`kafka/`](kafka/README.md) | log, partition, key, consumer group, offset, lag, replay | ~1 jam |
| 2 | [`rabbitmq/`](rabbitmq/README.md) | queue, ack, prefetch, exchange (fanout/topic), dead-letter | ~1 jam |
| 3 | [`compare/`](#lab-3-eksperimen-yang-sama-di-dua-broker) | eksperimen yang sama di dua broker, hasilnya dijejerkan | 5 menit |

**Prasyarat:** Docker Desktop (jalan), Python 3.10+.

---

## Bedanya dalam satu kalimat

* **Kafka = buku log.** Pesan ditulis di ujung log dan *tidak dihapus* saat dibaca. Tiap pembaca cuma
  memindahkan "bookmark" (offset) miliknya sendiri. Bisa diputar ulang kapan saja.
* **RabbitMQ = kantor pos.** Pesan diantar ke kotak surat (queue) yang cocok dengan aturan routing,
  diambil, di-ack, lalu *hilang*. Broker yang pintar (routing, retry, DLQ), consumer yang simpel.

Hampir semua perbedaan lain turunan dari dua kalimat itu.

## Tabel perbandingan

| Aspek | Kafka | RabbitMQ |
|---|---|---|
| Model | Distributed commit log | Message broker (AMQP), smart broker |
| Setelah dibaca | Tetap ada sampai retention (default 7 hari, bisa selamanya) | Dihapus setelah ack |
| Replay / baca ulang | Ya, reset offset | Tidak (kecuali pakai RabbitMQ *Streams*) |
| Consumer baru telat join | Bisa baca dari awal | Tidak dapat pesan lama |
| Routing | Hanya topic + key → partition | direct, topic (`*`/`#`), fanout, headers |
| Urutan | Dijamin per partition (per key) | Per queue, kalau 1 consumer |
| Scale consumer | Maks = jumlah partition per group | Tambah worker bebas di satu queue |
| Siapa yang track posisi | Consumer (offset) | Broker (ack per pesan) |
| Retry / DLQ | Bikin sendiri (topic retry, DLQ topic) | Bawaan: nack, TTL, dead-letter exchange |
| Prioritas pesan | Tidak ada | Ada (priority queue) |
| Delay / TTL per pesan | Tidak ada bawaan | Ada (TTL, delayed-message plugin) |
| Request/reply (RPC) | Canggung | Natural (`reply_to` + `correlation_id`) |
| Throughput | Sangat tinggi (jutaan msg/s per cluster), batching + sequential disk | Tinggi (puluhan–ratusan ribu msg/s), latensi per pesan rendah |
| Ekosistem | Kafka Connect, Kafka Streams, ksqlDB, Flink, schema registry | Plugin, banyak bahasa, STOMP/MQTT |
| Operasional | Lebih berat (partition, retention, rebalance, disk sizing) | Lebih ringan untuk mulai |

## Kapan pakai yang mana

**Pilih Kafka kalau:**
* Event yang sama dibaca **banyak tim/service**, termasuk service yang *belum ada* hari ini.
* Butuh **replay**: bug di consumer → perbaiki → proses ulang data kemarin.
* **Event streaming / analytics**: clickstream, log, metrics, CDC dari database, pipeline ke data lake.
* **Event sourcing** atau audit trail: log adalah sumber kebenaran.
* Volume sangat besar dan butuh **urutan per entitas** (per user, per order) → key = entity id.

**Pilih RabbitMQ kalau:**
* **Task queue / background job**: kirim email, resize gambar, generate PDF. Tiap job dikerjakan sekali.
* Butuh **routing kompleks**: pesan ke subset consumer berdasarkan pola (`order.*.eu`).
* Butuh **retry, delay, TTL, prioritas, DLQ** tanpa bikin sendiri.
* **RPC / request-reply** antar service.
* Volume sedang, tim kecil, ingin cepat jalan dengan operasional ringan.

**Pertanyaan yang bisa langsung memutuskan:**

1. *"Kalau besok ada service baru, apakah dia perlu data lama?"* Ya → Kafka.
2. *"Pesan ini perintah ('kerjakan X') atau fakta ('X sudah terjadi')?"* Perintah → RabbitMQ. Fakta → Kafka.
3. *"Apakah tiap pesan harus dikerjakan tepat satu worker, dengan retry per pesan?"* Ya → RabbitMQ.
4. *"Butuh baca ulang setelah deploy fix?"* Ya → Kafka.
5. *"Routing-nya lebih dari 'per topic'?"* Ya → RabbitMQ.

Banyak sistem besar pakai **dua-duanya**: Kafka sebagai tulang punggung event ("OrderPlaced"),
RabbitMQ untuk job queue di dalam satu service ("kirim email konfirmasi").

## Pertimbangan lain (yang sering dilupakan)

* **Delivery guarantee.** Dua-duanya at-least-once secara praktis → **consumer harus idempotent**
  (Kafka lesson 6, RabbitMQ exercise 6). Exactly-once Kafka hanya berlaku di dalam Kafka (transactions).
* **Hot partition / hot key.** Di Kafka, key yang terlalu populer bikin satu partition kebanjiran
  (Kafka lesson 1). Pilih key dengan banyak nilai unik.
* **Jumlah partition = batas paralelisme.** Tidak bisa dikurangi, dan menambah mengubah key → partition
  (urutan per key bisa kacau). Rencanakan dari awal (Kafka exercise 6).
* **Poison message.** Di RabbitMQ: nack `requeue=False` → DLQ (lesson 04). Di Kafka: satu pesan rusak
  memblokir partition kalau kamu tidak skip/kirim ke DLQ topic sendiri.
* **Backpressure.** RabbitMQ: queue menumpuk di memori/disk broker, bisa memicu flow control.
  Kafka: lag naik tapi broker santai, data ada di disk. Monitor **lag** (Kafka) / **queue depth** (RabbitMQ).
* **Retensi = biaya disk.** Kafka menyimpan semuanya selama retention. Hitung `msg/s × ukuran × detik retensi × replication`.
* **Managed service.** Confluent Cloud / AWS MSK / Redpanda vs CloudAMQP / Amazon MQ. Sering lebih murah
  daripada mengoperasikan sendiri.
* **RabbitMQ Streams & Quorum Queues.** RabbitMQ modern punya *streams* (log mirip Kafka, bisa replay)
  dan *quorum queues* (replikasi aman). Jadi garisnya makin tipis, tapi filosofi dasarnya tetap.

---

## Lab 3: eksperimen yang sama di dua broker

Kerjakan setelah lab 1 dan 2. Kedua stack harus jalan:

```powershell
cd kafka;    docker compose up -d; cd ..
cd rabbitmq; docker compose up -d; cd ..
cd compare
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python side_by_side.py
```

Yang diharapkan:

```
1. new subscriber AFTER messages were sent   | Kafka: [0, 1, 2]  | RabbitMQ: []
2a. first read                               | Kafka: [0, 1, 2]  | RabbitMQ: [0, 1, 2]
2b. same reader reads again                  | Kafka: []         | RabbitMQ: []
2c. a NEW reader wants the same messages     | Kafka: [0, 1, 2]  | RabbitMQ: impossible (already deleted)
```

Baris 1 dan 2c adalah inti perbedaannya. Baris 2b menunjukkan kemiripannya: dua-duanya ingat
"sudah dibaca" untuk reader yang sama, tapi Kafka menyimpannya sebagai offset milik reader,
RabbitMQ dengan menghapus pesannya.

## Latihan desain (tanpa kode, jawab sendiri dulu)

1. Aplikasi ojek online: lokasi driver dikirim tiap 2 detik dari 100k driver, dipakai oleh matching,
   peta live, dan tim data. Kafka atau RabbitMQ? Key apa?
2. Toko online: setelah checkout, kirim email + generate invoice PDF. Gagal → retry 3x dengan jeda.
3. Bank: semua transaksi harus bisa diaudit dan dihitung ulang saldonya dari nol.
4. Sistem notifikasi: user pilih mau notifikasi `promo.*`, `order.shipped.*`, atau semua.

<details><summary>Jawaban singkat</summary>

1. Kafka, key = `driver_id` (urutan per driver, banyak consumer group, volume besar).
2. RabbitMQ (task queue + retry queue dengan TTL + DLQ).
3. Kafka (log sebagai event store, retention panjang/compacted, replay).
4. RabbitMQ topic exchange, binding per preferensi user.
</details>

## Clean up semua

```powershell
cd kafka;    docker compose down -v; cd ..
cd rabbitmq; docker compose down -v; cd ..
```
