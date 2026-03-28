# System Architecture Report

**Project:** NYC Taxi Real-Time Streaming Analytics  
**Course:** CS4109 – Assignment 3  
**Scope:** This document describes the logical and physical architecture of the streaming pipeline as implemented in this repository (`producer.py`, `consumer.py`, Docker Compose, and supporting assets).

---

## 1. Purpose and Context

The system demonstrates a **batch-to-stream** pattern: historical NYC Yellow Taxi trips stored as **Apache Parquet** files are read row-by-row, published to **Apache Kafka**, and consumed by a single analytics application that maintains **in-memory aggregates** and exposes them through a **terminal UI (Rich)** and a **web UI (Flask + Chart.js)**.

The design priorities are educational clarity, local reproducibility (Docker), and throughput sufficient for coursework-scale datasets—not multi-tenant production clustering.

---

## 2. High-Level Architecture

The architecture follows a **linear pipeline** with three major tiers plus presentation:

| Tier | Responsibility | Primary artifacts |
|------|----------------|---------------------|
| **Data plane (static)** | Acquire and cache TLC Parquet under `dataset/` | `data/download_taxi_data.py` (not executed at runtime by the pipeline) |
| **Ingestion** | Read Parquet, validate, serialize JSON, produce to Kafka | `producer.py` |
| **Messaging** | Durable, ordered-by-partition log with consumer groups | Kafka topic `taxi_trips`, ZooKeeper coordination |
| **Processing & serving** | Consume, aggregate, serve HTTP + terminal | `consumer.py`, `templates/index.html` |

Conceptually:

```text
  Parquet files (dataset/)
           │
           ▼
    ┌──────────────┐     ┌─────────────────────────┐     ┌─────────────────────┐
    │   Producer   │────▶│  Kafka (taxi_trips)     │────▶│  Consumer process     │
    │ producer.py  │     │  4 partitions, 24h ret. │     │  analytics + UIs    │
    └──────────────┘     └─────────────────────────┘     └──────────┬────────────┘
                                                                    │
                                         ┌──────────────────────────┴──────────────────────────┐
                                         ▼                                                    ▼
                              Rich terminal dashboard (`Live`)                    Flask `/` + `/api/stats`
                                         │                                                    │
                                         └──────────────────────┬───────────────────────────┘
                                                                ▼
                                                    Shared in-memory `TaxiState`
```

---

## 3. Infrastructure Layer (Docker Compose)

**Services** (`docker-compose.yml`):

- **ZooKeeper** (`confluentinc/cp-zookeeper:7.5.0`, port **2181**): cluster metadata and coordination for Kafka.
- **Kafka broker** (`confluentinc/cp-kafka:7.5.0`, port **9092**): message broker. **Advertised listener** is `PLAINTEXT://localhost:9092`, so producers and consumers on the host connect to `localhost:9092`.

**Topic-related defaults** (environment variables on the broker):

- **`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"`** — the topic may be created implicitly when first written.
- **`KAFKA_NUM_PARTITIONS: 4`** — default partition count for auto-created topics.
- **`KAFKA_LOG_RETENTION_HOURS: 24`** — retained log data expires after 24 hours (replay window for consumers).
- **`KAFKA_MESSAGE_MAX_BYTES: 1048576`** — upper bound on message size (1 MB).
- **Persistent volume** `kafka_data` — broker log segments survive container restarts unless volumes are removed.

**Health checks** ensure ZooKeeper is healthy before Kafka starts, and Kafka exposes readiness via `kafka-broker-api-versions`.

---

## 4. Producer Architecture (`producer.py`)

### 4.1 Responsibilities

1. Discover all `*.parquet` files under `dataset/` recursively.
2. Load **only required columns** (listed in `REQUIRED_COLUMNS`) to limit memory.
3. For each row: **validate** (non-negative fares/distance, plausible passenger count), **map** TLC column names to a canonical JSON schema, compute **`is_airport_trip`** from pickup/dropoff zone IDs (JFK/LGA/EWR), attach **`ingestion_ts`** (UTC).
4. **Produce** each valid record to topic **`taxi_trips`** with **message key** = stringified **`pu_location_id`** (pickup zone). That key choice tends to spread load across partitions by geographic zone.

### 4.2 Kafka producer client settings

- **Value serializer:** JSON UTF-8.
- **Batching:** `batch_size=16384`, `linger_ms=5` — small batches for throughput without huge latency.
- **Compression:** `lz4`.
- **Durability:** `acks="all"` — wait for all in-sync replicas (single broker: still meaningful for the coursework setup).
- **Retries:** 3.

### 4.3 Flow control

- Rows are iterated in **chunks** of `CHUNK_SIZE` (1000) with **`flush()`** after each chunk to bound buffering.
- **`MESSAGE_DELAY`** (default 0.001 s) throttles publish rate to simulate a steadier stream.
- Progress is logged every **`LOG_EVERY_N`** (5000) messages to `producer.log` and stdout.

---

## 5. Consumer Architecture (`consumer.py`)

### 5.1 Process model

One OS process runs:

1. **Flask** in a **daemon thread** — binds `0.0.0.0:5050`, serves `GET /` (HTML) and **`GET /api/stats`** (JSON snapshot of aggregates).
2. **Kafka consumer loop** on the **main thread** — drives a **Rich `Live`** full-screen terminal UI, refreshed at **`TERMINAL_REFRESH_HZ`** (1 Hz).

This split avoids blocking the web server on Kafka polling while keeping a single shared state object.

### 5.2 Consumer group and offsets

- **Group ID:** `taxi_analytics_group`.
- **`auto_offset_reset="earliest"`** — if no committed offset exists, replay from the beginning of the log.
- **`enable_auto_commit=True`**, **`auto_commit_interval_ms=5000`** — offsets committed periodically (at-least-once delivery semantics; duplicates possible on failure, acceptable for count/revenue aggregates in this assignment).
- **`max_poll_records=500`** — batch size per poll.
- **`consumer_timeout_ms=1000`** — poll timeout.

### 5.3 Shared state (`TaxiState`)

All metrics are held in a **`dataclass`** protected by a **`threading.Lock`**. The Kafka poll loop calls **`process(record)`** under the lock; Flask’s **`/api/stats`** and Rich’s **`make_terminal_layout()`** also take the lock when reading. This is a **coarse-grained lock**—simple and correct for a single consumer thread plus occasional HTTP reads.

### 5.4 Analytics mapping (actual code)

The implementation maps metrics as follows (aligned with `process()` and dashboard panels):

| ID | Metric | State structures |
|----|--------|-------------------|
| **A1** | Revenue per minute | `minute_revenue` keyed by `"YYYY-MM-DD HH:MM"` using `total_amount` |
| **A2** | Top pickup zones | `pickup_counter` (`Counter` on `PULocationID`) |
| **A3** | Trip demand per minute | `minute_trips` per minute key |
| **A4** | Average fare by hour | `hour_fare[h]` with sum and count of `fare_amount` for hours 0–23 |
| **A5** | Airport vs non-airport revenue | `airport_revenue`, `non_airport_revenue` (uses `is_airport_trip` from producer) |
| **A6** | Congestion by hour | `hour_trips` — trip counts per hour of day |
| **A7** | Top routes | `route_counter` on `(pu, do)` pairs |
| **A8** | Average trip duration by zone | `zone_duration` — mean seconds from pickup to dropoff per `PULocationID`, filtered to 0–7200 s |

A **deque** of the last 15 trips feeds a “live feed” in the web client (`recent_trips` in JSON).

### 5.5 Presentation layer

- **Rich:** Builds a **`Layout`** of **`Panel`** / **`Table`** widgets; updated after each poll cycle. No separate analytics log write appears in the shown `consumer.py` excerpt—the README may refer to optional or legacy logging; the authoritative behavior is file logging to **`consumer.log`** for the root logger at WARNING for Kafka noise suppression.
- **Flask:** Renders **`templates/index.html`**. The browser polls **`/api/stats`** (the template uses Chart.js for charts and supports dark/light themes via `data-theme`).

---

## 6. Orchestration (`run_pipeline.py`)

Optional **Windows-oriented** launcher:

1. Runs **`docker compose up -d`** (subprocess).
2. Starts **`consumer.py`** in a **new console** (`CREATE_NEW_CONSOLE` on Windows).
3. Waits 15 seconds.
4. Starts **`producer.py`** in another new console.

This coordinates Docker and the two Python processes without a process supervisor. The user keeps the launcher window open until Ctrl+C.

---

## 7. Data Schema (Kafka message)

Producer-emitted JSON (conceptually) includes fields such as: `vendor_id`, `pickup_dt`, `dropoff_dt`, `passenger_count`, `trip_distance`, `pu_location_id`, `do_location_id`, monetary fields, `is_airport_trip`, `ingestion_ts`. The consumer only relies on the subset used in **`process()`** (see §5.4).

---

## 8. Non-Functional Characteristics

| Aspect | Behavior in this project |
|--------|---------------------------|
| **Scalability** | Single consumer process; horizontal scale would require partitioned state or external store (out of scope). |
| **Fault tolerance** | Kafka retains data 24h; consumer group offsets allow restart. Producer is “run to completion” over files. |
| **Consistency** | In-memory aggregates are **eventually consistent** with the stream; no exactly-once semantics. |
| **Security** | PLAINTEXT to `localhost` only—suitable for local development, not for untrusted networks. |

---

## 9. Related Artifacts

- **`architecture.mmd`** — Mermaid flowchart variant of the pipeline (conceptual; partition-to-zone ranges there are illustrative; actual partition assignment is Kafka’s hash of the key modulo partition count).
- **`README.md`** — Operational instructions, screenshots, and configuration tables.

---

## 10. Summary

The system is a **classic Kafka producer–consumer pipeline** with **file-backed ingestion**, **JSON messages** on a **multi-partition topic**, and a **stateful single consumer** that implements **eight rolling analytics** over a shared locked state. **Dual dashboards** reuse the same snapshot API and terminal layout builder, minimizing duplication while demonstrating both CLI and web visualization suitable for the course assignment.
