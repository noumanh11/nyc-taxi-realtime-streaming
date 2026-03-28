# 🚕 NYC Taxi Real-Time Streaming Analytics

**CS4109 – Assignment 3** | Apache Kafka | Real-Time Data Processing | Python

A high-performance real-time analytics pipeline for NYC Yellow Taxi trip data using Apache Kafka, Docker, and Python. The system ingests millions of taxi records, processes them in real-time, and surfaces actionable analytics through dual dashboards (terminal & web).

---

## 📋 Table of Contents

1. [Overview](#overview)
2. [Key Features](#key-features)
3. [Technology Stack](#technology-stack)
4. [System Architecture](#system-architecture)
5. [Project Structure](#project-structure)
6. [Prerequisites](#prerequisites)
7. [Installation & Setup](#installation--setup)
8. [Running the System](#running-the-system)
9. [Analytics Explained](#analytics-explained)
10. [Dashboards](#dashboards)
11. [Screenshots](#screenshots)
12. [Kafka Management](#kafka-management)
13. [Configuration Guide](#configuration-guide)
14. [Troubleshooting](#troubleshooting)
15. [Performance Notes](#performance-notes)
16. [Cleanup](#cleanup)

---

## 🎯 Overview

This project implements a **distributed real-time streaming analytics pipeline** that processes NYC Yellow Taxi trip data at scale. The system demonstrates core concepts in:

- **Stream Processing**: Event-driven architecture consuming Kafka messages
- **Data Validation**: Schema validation and cleansing pipelines
- **Real-Time Analytics**: Aggregations, windowing, and stateful computations
- **Multi-Protocol Dashboards**: Terminal UI (Rich) and REST API (Flask)
- **Container Orchestration**: Docker-based Kafka cluster with ZooKeeper coordination

### Use Case
Track and analyze NYC taxi operations in real-time:
- Monitor revenue streams per minute
- Identify congestion patterns by hour
- Track airport passenger volume
- Analyze route popularity
- Calculate operational metrics (duration, fare averages)

---

## ✨ Key Features

| Feature | Description |
|---------|-------------|
| **Real-Time Streaming** | Kafka-based event stream processes millions of taxi records |
| **8 Analytics Metrics** | Revenue, demand, congestion, routes, airport traffic, & more |
| **Dual Dashboards** | Terminal dashboard (Rich) + Web API (Flask) with real-time updates |
| **Data Validation** | Automatic cleaning, null handling, and sanity checks |
| **Horizontal Scalability** | 4-partition Kafka topic for parallel processing |
| **24-Hour Retention** | Kafka message retention for replay and audit |
| **Production Logging** | Thread-safe logs for producer, consumer, and analytics |

---

## 🛠️ Technology Stack

```
Frontend:
  • Rich 13.7.1         – Terminal UI with live updates
  • Flask 3.0.3         – RESTful web API & dashboard

Backend:
  • Kafka 7.5.0         – Distributed message broker
  • ZooKeeper 7.5.0     – Cluster coordination
  • kafka-python 2.0.2  – Python Kafka client
  • Pandas 2.2.2        – Data processing
  • PyArrow 23.0.1      – Parquet file I/O

Infrastructure:
  • Docker Compose      – Container orchestration
  • Python 3.9+         – Core language
```

---

## 🏗️ System Architecture

The system follows a **pipeline architecture** with clear data flow stages:

```mermaid
%%{init: {
  "theme": "dark",
  "themeVariables": {
    "primaryColor": "#1e3a5f",
    "primaryTextColor": "#e8f0ff",
    "primaryBorderColor": "#58a6ff",
    "lineColor": "#58a6ff",
    "secondaryColor": "#0d1b2a",
    "tertiaryColor": "#161f2e",
    "tertiaryTextColor": "#e8f0ff",
    "background": "#0d1117",
    "mainBkg": "#0d1117",
    "clusterBkg": "#161f2e",
    "clusterBorder": "#30363d",
    "fontSize": "12px"
  }
}}%%

architecture-beta
    group datasource(cloud)[DATA SOURCE]
        service tlc_api(internet)[TLC HTTPS API]
        service download_script(disk)[Download Data]
    
    group producer_layer(server)[PRODUCER STAGE]
        service parquet_reader(disk)[Parquet Reader]
        service data_validator(database)[Validator]
        service json_serializer(disk)[Serializer]
        service kafka_producer(server)[Producer Client]
    
    group kafka_core(cloud)[KAFKA CLUSTER]
        service zookeeper(database)[ZooKeeper 2181]
        service kafka_broker(server)[Broker 9092]
    
    group topic_layer(disk)[TOPICS]
        service partition_0(disk)[P0]
        service partition_1(disk)[P1]
        service partition_2(disk)[P2]
        service partition_3(disk)[P3]
    
    group consumer_layer(server)[CONSUMER STAGE]
        service kafka_consumer(server)[Consumer]
        service msg_processor(database)[Processor]
    
    group analytics_a(database)[ANALYTICS GROUP A]
        service metric_a1(disk)[Revenue Min]
        service metric_a2(disk)[Top Zones]
        service metric_a3(disk)[Demand Min]
        service metric_a4(disk)[Avg Fare]
    
    group analytics_b(database)[ANALYTICS GROUP B]
        service metric_a5(disk)[Top Routes]
        service metric_a6(disk)[Duration]
        service metric_a7(disk)[Airport Pct]
        service metric_a8(disk)[Congestion]
    
    group output_ui(cloud)[DASHBOARDS]
        service rich_ui(server)[Terminal UI]
        service flask_server(server)[Web API 5050]
        service web_dashboard(internet)[Web Page]
    
    group monitoring(database)[LOGS]
        service log_producer(disk)[Producer Log]
        service log_consumer(disk)[Consumer Log]
        service log_analytics(disk)[Analytics Log]
    
    tlc_api:R --> L:download_script
    download_script:R --> L:parquet_reader
    
    parquet_reader:R --> L:data_validator
    data_validator:R --> L:json_serializer
    json_serializer:R --> L:kafka_producer
    
    kafka_producer:B --> T:kafka_broker
    kafka_broker:R --> L:zookeeper
    kafka_broker:B --> T:partition_0
    kafka_broker:B --> T:partition_1
    kafka_broker:B --> T:partition_2
    kafka_broker:B --> T:partition_3
    
    partition_0:B --> T:kafka_consumer
    partition_1:B --> T:kafka_consumer
    partition_2:B --> T:kafka_consumer
    partition_3:B --> T:kafka_consumer
    
    kafka_consumer:R --> L:msg_processor
    
    msg_processor:B --> T:metric_a1
    msg_processor:B --> T:metric_a2
    msg_processor:B --> T:metric_a3
    msg_processor:B --> T:metric_a4
    msg_processor:B --> T:metric_a5
    msg_processor:B --> T:metric_a6
    msg_processor:B --> T:metric_a7
    msg_processor:B --> T:metric_a8
    
    metric_a1:B --> T:rich_ui
    metric_a4:B --> T:flask_server
    metric_a5:B --> T:flask_server
    metric_a8:B --> T:flask_server
    
    flask_server:R --> L:web_dashboard
    
    kafka_producer:R --> L:log_producer
    msg_processor:R --> L:log_consumer
    metric_a1:R --> L:log_analytics
```

### Architecture Components

| Layer | Component | Purpose |
|-------|-----------|---------|
| **Data Source** | NYC TLC API | Yellow taxi data in Parquet format (2020-2026) |
| **Data Ingestion** | download_taxi_data.py | Fetches and organizes monthly data files by year |
| **Producer** | producer.py | Reads, validates, serializes, publishes 1000+ msg/sec |
| **Message Broker** | Kafka Cluster + ZooKeeper | 4-partition distributed topic (24h retention) |
| **Consumer** | consumer.py | Stateful aggregation and real-time analytics |
| **Analytics** | 8 Compute Metrics | Revenue, zones, demand, fares, routes, duration, airports, congestion |
| **Output** | Dual Dashboards | Rich terminal UI + Flask web API with live updates |
| **Monitoring** | Log Files | producer.log, consumer.log, analytics_output.log |

---

## 📁 Project Structure

```
nyc-taxi-realtime-streaming/
│
├── README.md                      # This file – full documentation
├── requirements.txt               # Python package dependencies
├── architecture.mmd               # Mermaid system diagram
├── docker-compose.yml             # Kafka + ZooKeeper Docker setup
│
├── producer.py                    # Data ingestion pipeline
│   └──  Reads parquet → validates → serializes → publishes to Kafka
│
├── consumer.py                    # Real-time analytics engine
│   └──  Consumes messages → aggregates → dual dashboards (terminal + web)
│
├── run_pipeline.py               # Optional: start Docker, then consumer + producer (new consoles; Windows-friendly)
│
├── templates/
│   └── index.html                # Flask web dashboard (Chart.js, dark/light theme toggle)
│
├── data/
│   └── download_taxi_data.py      # Dataset downloader for NYC TLC data
│       └──  Fetches parquet files from cloud, organizes by year/month
│
├── dataset/                       # Local data cache (git-ignored)
│   ├── 2020/
│   │   ├── yellow_tripdata_2020-01.parquet
│   │   ├── yellow_tripdata_2020-02.parquet
│   │   └── ...
│   ├── 2021/
│   └── ...
│
├── analysis/
│   └── taxi_data_analysis_complete.ipynb  # Exploratory data analysis
│
├── docs/
│   ├── Big_Data_Asst_03.pdf           # Course assignment brief (PDF)
│   └── SYSTEM_ARCHITECTURE_REPORT.md  # System architecture report (pipeline, Kafka, consumer)
│
├── snapshots/                     # README figures (see [Screenshots](#screenshots))
│   ├── terminal_pipeline_docker-compose.png   # Docker + run_pipeline.py orchestration
│   ├── terminal_producer.png                  # Producer log (Kafka topic taxi_trips)
│   ├── terminal_rich_dashboard.png            # Rich TUI in the terminal
│   ├── terminal_dashboard_black_1.png         # Web UI — dark theme
│   ├── terminal_dashboard_black_2.png         # Web UI — dark theme (footer / second view)
│   ├── terminal_dashboard_white_1.png          # Web UI — light theme
│   └── terminal_dashboard_white_2.png          # Web UI — light theme (second view)
│
└── logs/ (auto-created)
    ├── producer.log               # Producer ingestion logs
    ├── consumer.log               # Consumer processing logs
    └── analytics_output.log       # Analytics computation logs
```

---

## 📋 Prerequisites

### System Requirements
- **OS**: Windows, macOS, or Linux
- **Docker**: v20.10+ with Docker Compose v1.29+
  - [Install Docker Desktop](https://www.docker.com/products/docker-desktop)
- **Python**: 3.9, 3.10, or 3.11
  - Check version: `python --version`
- **Disk Space**: ~10 GB for full dataset (30 GB for all taxi data 2020–2026)
- **RAM**: 4 GB minimum (8 GB recommended)
- **Network**: Internet connection for dataset download

### Check Prerequisites
```bash
# Verify Docker
docker --version              # Docker version 20.10+
docker-compose --version      # Docker Compose version 1.29+

# Verify Python
python --version              # Python 3.9+
pip --version                 # pip for package installation

# Verify ports are free
# Windows: netstat -ano | findstr :9092,2181,5050
# macOS/Linux: lsof -i :9092,2181,5050
```

---

## ⚙️ Installation & Setup

### Step 1: Clone/Download Project
```bash
cd /path/to/project
ls -la           # Verify core files exist (producer.py, consumer.py, etc.)
```

### Step 2: Install Python Dependencies
```bash
# Create virtual environment (recommended)
python -m venv venv

# Activate virtual environment
# On Windows:
venv\Scripts\activate
# On macOS/Linux:
source venv/bin/activate

# Install required packages
pip install -r requirements.txt

# Verify installation
python -c "import kafka, pandas, flask, rich; print('✓ All imports successful')"
```

### Step 3: Start Kafka Infrastructure
```bash
# Start ZooKeeper and Kafka brokers in background
docker-compose up -d

# Monitor startup progress (~30 seconds typical)
docker-compose logs -f --tail=50

# Verify services are healthy
docker-compose ps

# Expected output:
# NAME        STATUS
# zookeeper   Up (healthy)
# kafka       Up (healthy)

# Verify Kafka is responding
docker exec -it kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

### Step 4: Download Taxi Data
```bash
# Option A: TEST MODE (4 random samples, ~200 MB, quick)
python data/download_taxi_data.py

# Option B: FULL MODE (all data 2020–2026, ~30 GB, ~30 min)
# Edit data/download_taxi_data.py and set TEST_MODE = False
# Then run:
python data/download_taxi_data.py

# Monitor download progress
ls -lh dataset/2020/        # View downloaded files
du -sh dataset/             # Total size
```

### Step 5: Verify Kafka Topic Setup
```bash
# List topics (taxi_trips should be auto-created or create manually)
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Create topic manually (if needed)
docker exec -it kafka kafka-topics \
  --create \
  --topic taxi_trips \
  --bootstrap-server localhost:9092 \
  --partitions 4 \
  --replication-factor 1 \
  --config retention.ms=86400000

# Describe topic properties
docker exec -it kafka kafka-topics \
  --describe \
  --topic taxi_trips \
  --bootstrap-server localhost:9092
```

---

## 🚀 Running the System

### Recommended: Open 3 Terminal Windows

#### Terminal 1: Consumer (Real-Time Analytics)
```bash
# Terminal 1 - Start consumer first (waits for messages)
python consumer.py

# Expected output:
# [CONSUMER] Starting Kafka consumer group: taxi_analytics_group
# [CONSUMER] Listening on topic: taxi_trips
# [CONSUMER] Dashboards ready:
#   • Terminal: updating live (Rich UI)
#   • Web:      http://localhost:5050
#
# ... (waiting for producer to send messages)
```

#### Terminal 2: Producer (Data Ingestion)
```bash
# Terminal 2 - Start producer (ingests data)
python producer.py

# Expected output:
# [PRODUCER] Scanning dataset folder: dataset/
# [PRODUCER] Found files: ['dataset/2020/yellow_tripdata_2020-01.parquet', ...]
# [PRODUCER] Processing dataset/2020/yellow_tripdata_2020-01.parquet
# [PRODUCER] Chunk 1: 1000 messages → 987 valid, 13 dropped (validation)
# [PRODUCER] Chunk 2: 1000 messages → 998 valid, 2 dropped (validation)
# [PRODUCER] Progress: 50,000 messages sent | Rate: 1,234 msg/sec
# ...
```

#### Terminal 3: Monitor (Optional)
```bash
# Terminal 3 - Monitor Kafka metrics (optional)
watch -n 2 "docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group taxi_analytics_group"

# Or one-time check:
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group taxi_analytics_group
```

### Alternative: Unified launcher (`run_pipeline.py`)

On **Windows**, you can bring up Kafka, start the consumer, wait 15 seconds, then start the producer—all from one terminal. The script opens **new console windows** for the consumer and producer (requires an activated `venv` with the same Python used in the project).

```powershell
docker compose up -d    # or: docker-compose up -d
python .\run_pipeline.py
```

Expected output includes `[SUCCESS] PIPELINE IS RUNNING!`, the web URL `http://localhost:5050`, and the consumer/producer process IDs. Keep this window open; press `Ctrl+C` there to stop the launcher (stop the other windows separately if needed).

### Output Examples

**Consumer Terminal (Rich Dashboard)**
```
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  NYC TAXI ANALYTICS — 128,450 messages processed
  Uptime: 5m 23s | Rate: 434 msg/sec | Lag: 12,500 messages
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

[ A1 • REVENUE PER MINUTE ]
2024-10-25 14:30 ▁▂▃█▇▆▅▃▂   Revenue: $54,230.45

[ A2 • TOP 10 PICKUP ZONES ]
  1. 237 (Upper East Side) ━━━━━━━━━━ 1,245 trips
  2. 161 (Midtown Center)  ━━━━━━ 823 trips
  3. 142 (Hell's Kitchen)  ━━━━━━ 756 trips
  ...

[ A4 • AVERAGE FARE BY HOUR ]
Hour:  0h   4h   8h  12h  16h  20h  24h
        $14.32 $12.50 $15.87 $13.20 $16.45 $ $18.90
```

**Web Dashboard (http://localhost:5050)**

Served from `templates/index.html` with **Chart.js**; use the header control to switch **dark** and **light** themes. The page shows KPI cards (messages, revenue, airport share, peak hour), revenue and demand line charts, top pickup zones, hourly congestion and average fare bars, top routes and duration tables, an airport vs non-airport donut, and a live trip feed.

---

## 📊 Analytics Explained

The system computes **8 real-time analytics metrics**:

### A1: Revenue per Minute
- **Metric**: `SUM(total_amount)` grouped by minute window
- **Use Case**: Track revenue trends, identify peak earning periods
- **Output**: Time-series line chart with values

### A2: Top 10 Pickup Locations
- **Metric**: Frequency count of `PULocationID` (pickup zones)
- **Use Case**: Identify high-demand neighborhoods, optimize driver deployment
- **Output**: Ranked bar chart (top 10 zones)
- **Zones**: 1–265 representing NYC geographic zones

### A3: Trip Demand per Minute
- **Metric**: `COUNT(*)` of trips grouped by minute window
- **Use Case**: Monitor demand fluctuations in real-time
- **Output**: Time-series bar chart

### A4: Average Fare per Hour
- **Metric**: Running mean of `fare_amount` by hour (0–23)
- **Use Case**: Analyze surge pricing patterns, time-of-day monetization
- **Output**: 24-hour line chart with hourly aggregates

### A5: Airport Revenue Share
- **Metric**: Revenue split between airport-related trips (`is_airport_trip` from producer) vs. other trips
- **Airports**: JFK (zone 132), LaGuardia (zone 138), Newark (zone 1)
- **Use Case**: Track airport passenger volume and dedicated revenue
- **Output**: Donut chart and summary totals

### A6: Congestion Pattern by Hour
- **Metric**: Trip count aggregated by hour of day (0–23) on pickup time
- **Use Case**: Identify peak hours, dispatch planning
- **Output**: Bar chart with peak hours highlighted

### A7: Top 10 Routes
- **Metric**: Frequency count of `(PULocationID, DOLocationID)` pairs
- **Use Case**: Traffic patterns and route popularity
- **Output**: Ranked table of (pickup → dropoff) pairs

### A8: Average Trip Duration per Zone
- **Metric**: Mean trip duration by `PULocationID` (pickup zone)
- **Use Case**: Zones with longer or shorter typical rides
- **Output**: Table of zone → average duration (minutes in UI)
- **Calculation**: `(dropoff_datetime - pickup_datetime).total_seconds()`, only 0–7200 s

---

## 📺 Dashboards

### Terminal Dashboard (Rich UI)

**Automatic Refresh**: Updates every 1 second

**Displayed Metrics**: All 8 analytics in scrollable format

**Colors**: 
- 🟢 Green: Active high values
- 🟡 Yellow: Moderate values  
- 🔴 Red: Low or anomalous values

**Log Output**: Metrics printed to `analytics_output.log` every 500 messages

### Web Dashboard (Flask)

**URL**: `http://localhost:5050`

**Port**: 5050 (configurable in `consumer.py`)

**UI**: Rendered from `templates/index.html` using **Chart.js** for charts; the page includes a **dark / light** theme toggle (see the web screenshots under [Screenshots](#screenshots)).

**Refresh Rate**: Auto-refreshes every 3 seconds

**Endpoints**:
```
GET /                  # HTML dashboard page
GET /api/stats         # JSON with all 8 metrics
GET /api/health        # Health check endpoint
```

**Response Format**:
```json
{
  "timestamp": "2024-10-25T14:35:22Z",
  "total_messages": 128450,
  "uptime_seconds": 323,
  "metrics": {
    "minute_revenue": {"2024-10-25 14:35": 5234.50},
    "pickup_counter": {"237": 1245, "161": 823},
    "avg_fare_per_hour": {"14": 15.87, "15": 16.45},
    ...
  }
}
```

---

## 📸 Screenshots

All figures live in [`snapshots/`](snapshots/) and use relative paths so they render on GitHub, GitLab, and typical Markdown previews.

Summary of what each file shows (aligned with the running system in this repo):

| File | What it depicts |
|------|-----------------|
| `terminal_pipeline_docker-compose.png` | **Orchestration:** `docker compose up -d`, `docker compose ps` (Kafka + ZooKeeper healthy), `docker images`, then `python .\\run_pipeline.py` with `[SUCCESS] PIPELINE IS RUNNING!`, web URL, and consumer/producer PIDs. |
| `terminal_producer.png` | **Producer log:** broker `localhost:9092`, topic `taxi_trips`, Parquet scan (e.g. dozens of files, millions of rows per file), progress lines every 5,000 messages (`Total sent: …`). |
| `terminal_rich_dashboard.png` | **Rich TUI** in the terminal: grid of tables/bars for revenue per minute, demand per minute, average fare by hour, top zones, top routes, congestion by hour, duration by zone, and airport revenue share (neon/dark terminal styling). |
| `terminal_dashboard_black_1.png`, `terminal_dashboard_black_2.png` | **Web dashboard** at `http://localhost:5050` — **dark** theme (“NYC TAXI COMMAND CENTER”): Chart.js line/bar/donut charts, KPI row, live trip feed; second image includes footer stack (Kafka, Python, Flask, Chart.js, Rich). |
| `terminal_dashboard_white_1.png`, `terminal_dashboard_white_2.png` | Same **web** UI in **light** theme (theme toggle in the page header). |

> **Note:** Filenames starting with `terminal_dashboard_*` are **browser** captures of the Flask/Chart.js UI, not the Rich terminal. The single **`terminal_rich_dashboard.png`** is the in-terminal Rich layout.

### Pipeline & Docker (`terminal_pipeline_docker-compose.png`)

Docker services come up, then the unified launcher confirms the pipeline and prints the dashboard URL and PIDs.

![PowerShell: docker compose, run_pipeline.py success, localhost:5050](snapshots/terminal_pipeline_docker-compose.png)

### Producer (`terminal_producer.png`)

Kafka producer connected to `taxi_trips`, streaming from local Parquet under `dataset/`.

![Producer log: taxi_trips topic, Parquet files, Total sent progress](snapshots/terminal_producer.png)

### Rich terminal dashboard (`terminal_rich_dashboard.png`)

Live analytics as rendered by **Rich** in the console (distinct from the web UI below).

![Rich TUI: NYC taxi streaming metrics in the terminal](snapshots/terminal_rich_dashboard.png)

### Web dashboard — dark theme (`templates/index.html` + Chart.js)

![Web UI dark theme: NYC TAXI COMMAND CENTER, charts and KPIs](snapshots/terminal_dashboard_black_1.png)

![Web UI dark theme: full layout including tech footer](snapshots/terminal_dashboard_black_2.png)

### Web dashboard — light theme

![Web UI light theme: command center, line and bar charts](snapshots/terminal_dashboard_white_1.png)

![Web UI light theme: alternate full-page view](snapshots/terminal_dashboard_white_2.png)

---

## 🔧 Kafka Management

### Check Topic Status
```bash
# List all topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Describe topic (partitions, replication, retention)
docker exec kafka kafka-topics \
  --describe \
  --topic taxi_trips \
  --bootstrap-server localhost:9092

# Output:
# Topic: taxi_trips   TopicId: abc123   PartitionCount: 4   ReplicationFactor: 1
# Topic: taxi_trips   Partition: 0   Leader: 1   Replicas: [1]   Isr: [1]
# Topic: taxi_trips   Partition: 1   Leader: 1   Replicas: [1]   Isr: [1]
# ...
```

### Monitor Consumer Group
```bash
# Check consumer group lag (messages behind)
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group taxi_analytics_group

# Output:
# GROUP                  TOPIC        PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# taxi_analytics_group   taxi_trips   0          25000           50000           25000
# taxi_analytics_group   taxi_trips   1          24500           50000           25500
# taxi_analytics_group   taxi_trips   2          25100           50000           24900
# taxi_analytics_group   taxi_trips   3          25400           50000           24600
# Total LAG: 100000
```

### Reset Consumer Position
```bash
# Reset to earliest message (process all data from start)
# WARNING: Consumer must be stopped first!
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group taxi_analytics_group \
  --reset-offsets \
  --to-earliest \
  --topic taxi_trips \
  --execute

# Reset to latest (skip to end)
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group taxi_analytics_group \
  --reset-offsets \
  --to-latest \
  --topic taxi_trips \
  --execute
```

### Consume Messages Directly
```bash
# View last 10 messages from topic
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic taxi_trips \
  --from-beginning \
  --max-messages 10

# View live messages
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic taxi_trips
```

### View Kafka Logs
```bash
# Check Kafka broker logs
docker-compose logs kafka --tail=100 -f

# Check ZooKeeper logs
docker-compose logs zookeeper --tail=100 -f

# Check Docker resource usage
docker stats kafka zookeeper
```

---

## ⚙️ Configuration Guide

### Producer Configuration (`producer.py`)

```python
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"    # Kafka broker address
TOPIC_NAME              = "taxi_trips"         # Kafka topic name
DATASET_FOLDER          = "dataset"            # Local dataset directory
CHUNK_SIZE              = 1000                 # Rows per pandas chunk
MESSAGE_DELAY           = 0.001                # Delay between messages (seconds)
LOG_EVERY_N             = 5000                 # Log progress every N messages
```

**Tuning Tips**:
- ↑ `MESSAGE_DELAY` → slower ingestion (more realistic)
- ↓ `MESSAGE_DELAY` → faster ingestion
- ↑ `CHUNK_SIZE` → less memory, fewer I/O operations
- ↓ `CHUNK_SIZE` → lower latency

### Consumer Configuration (`consumer.py`)

```python
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"    # Same as producer
TOPIC_NAME              = "taxi_trips"         # Same as producer
GROUP_ID                = "taxi_analytics_group"  # Consumer group name
FLASK_PORT              = 5050                 # Web dashboard port
TERMINAL_REFRESH_HZ     = 1                    # Terminal update frequency
```

### Docker Configuration (`docker-compose.yml`)

```yaml
KAFKA_LOG_RETENTION_HOURS: 24           # Message retention (24 hours)
KAFKA_LOG_SEGMENT_BYTES: 268435456      # 256 MB segment size
KAFKA_NUM_PARTITIONS: 4                 # Default partitions for auto-created topics
KAFKA_DEFAULT_REPLICATION_FACTOR: 1     # Single replica (for testing)
KAFKA_MESSAGE_MAX_BYTES: 1048576        # Max 1 MB per message
```

### Data Downloader Configuration (`data/download_taxi_data.py`)

```python
START_YEAR = 2020
END_YEAR = 2026
TEST_MODE = False              # False = download all, True = 4 random samples
NUM_TEST_SAMPLES = 4
```

---

## 🐛 Troubleshooting

### Issue: "Connection refused: localhost:9092"

**Cause**: Kafka broker not running or not ready

**Solution**:
```bash
# Check if services are running
docker-compose ps

# Check Kafka readiness
docker-compose logs kafka | tail -20

# Restart services
docker-compose restart kafka

# Wait 30 seconds and try again
sleep 30
python consumer.py
```

### Issue: "No module named 'kafka'" or "No module named 'flask'"

**Cause**: Python dependencies not installed

**Solution**:
```bash
# Reinstall dependencies
pip install --upgrade -r requirements.txt

# Or install individually
pip install kafka-python==2.0.2 flask==3.0.3 rich==13.7.1

# Verify
python -c "import kafka; print(kafka.__version__)"
```

### Issue: "Topic taxi_trips does not exist"

**Cause**: Topic not created, or auto-create is disabled

**Solution**:
```bash
# Check if topic exists
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Create it manually
docker exec kafka kafka-topics \
  --create --topic taxi_trips \
  --bootstrap-server localhost:9092 \
  --partitions 4 --replication-factor 1
```

### Issue: Consumer receives no messages / Producer completes instantly

**Cause**: Producer processed all files and exited, or dataset folder is empty

**Solution**:
```bash
# Check if files were downloaded
ls -la dataset/2020/

# If empty, download data first
python data/download_taxi_data.py

# Verify file integrity
python -c "import pandas as pd; df = pd.read_parquet('dataset/2020/yellow_tripdata_2020-01.parquet'); print(f'Rows: {len(df)}')"
```

### Issue: High memory usage / Slow performance

**Cause**: Large dataset in memory, slow network

**Solution**:
```bash
# Reduce chunk size in producer.py
CHUNK_SIZE = 500  # Instead of 1000

# Or process fewer files
# Edit producer.py to limit files processed

# Monitor RAM
docker stats     # Check Docker container memory
free -h          # Check system memory (Linux)
```

### Issue: Web dashboard shows "API Unreachable" or 404 errors

**Cause**: Flask server not running or port conflict

**Solution**:
```bash
# Check if Flask is running
netstat -tulpn | grep 5050  # Linux
netstat -ano | findstr 5050  # Windows

# Change port in consumer.py if occupied
FLASK_PORT = 5051  # or any free port

# Access dashboard  
# Browser: http://localhost:5050
# Or from another machine: http://<your-ip>:5050
```

### Issue: "Address already in use" error for port 9092, 2181, or 5050

**Cause**: Port already in use by another service

**Solution**:
```bash
# List processes on port (Linux/macOS)
lsof -i :9092
lsof -i :2181

# Kill the process
kill -9 <PID>

# Or Docker: kill container
docker-compose down
docker rm kafka zookeeper
docker-compose up -d

# Change ports in files if persistent conflicts exist
```

### Issue: "SASL authentication failed" or "Group coordinator not available"

**Cause**: Kafka not fully initialized

**Solution**:
```bash
# Wait longer for startup
docker-compose logs kafka | grep "Started"

# Monitor logs during consumer startup
docker-compose logs -f kafka

# Restart if needed
docker-compose restart
```

---

## ⚡ Performance Notes

### Expected Performance

| Metric | Value |
|--------|-------|
| Message throughput (producer) | 500–2000 msg/sec |
| Message throughput (consumer) | 1000–5000 msg/sec |
| Kafka latency (p99) | 10–50 ms |
| Analytics computation cycle | 100–500 ms |
| Memory footprint (producer) | 150–300 MB |
| Memory footprint (consumer) | 200–400 MB |

### Optimization Tips

1. **Producer Throughput**
   - Reduce `MESSAGE_DELAY` to 0 for maximum speed
   - Increase `CHUNK_SIZE` to 5000 for batch efficiency
   - Use SSD for dataset storage

2. **Consumer Responsiveness**
   - Increase `TERMINAL_REFRESH_HZ` to 2–5 for more frequent updates
   - Reduce number of analytics windows maintained in memory

3. **Kafka Performance**
   - Increase `KAFKA_NUM_NETWORK_THREADS` to 8 in docker-compose.yml
   - Adjust `KAFKA_LOG_SEGMENT_BYTES` for your disk I/O

4. **System Resources**
   - Run on machine with 8+ GB RAM
   - Use SSD for Kafka data volumes
   - Dedicate CPU core if possible

---

## 🧹 Cleanup

### Stop Running Processes
```bash
# Terminal 1 & 2: Press Ctrl+C to stop producer and consumer

# Or forcefully kill
pkill -f producer.py
pkill -f consumer.py
```

### Stop Kafka & ZooKeeper
```bash
# Graceful shutdown
docker-compose down

# Remove containers and volumes (clean slate)
docker-compose down -v

# Verify stopped
docker-compose ps
```

### Remove Log Files
```bash
# Delete generated logs
rm -f producer.log consumer.log analytics_output.log

# Or clear selective logs
echo "" > producer.log
```

### Remove Downloaded Data (Optional)
```bash
# Keep for next run (recommended)
ls -lh dataset/

# Delete if needed (reclaim disk space)
rm -rf dataset/
```

### Full Cleanup (Start Fresh)
```bash
# Remove everything
docker-compose down -v
rm -f producer.log consumer.log analytics_output.log
rm -rf dataset/

# Deactivate virtual environment
deactivate
```

---

## 📚 Data Schema

### Message Schema (Kafka Topic: taxi_trips)

Each message is a JSON object representing one taxi trip:

```json
{
  "vendor_id": 1,
  "pickup_dt": "2020-01-01 10:30:45.123456",
  "dropoff_dt": "2020-01-01 10:45:22.654321",
  "passenger_count": 2,
  "trip_distance": 2.5,
  "pu_location_id": 237,
  "do_location_id": 75,
  "fare_amount": 12.50,
  "tip_amount": 2.50,
  "total_amount": 15.00,
  "payment_type": 1,
  "congestion_surcharge": 0.00,
  "airport_fee": 0.00,
  "is_airport_trip": false,
  "ingestion_ts": "2024-10-25T14:35:22.123456"
}
```

### Source Data (NYC TLC Parquet Files)

- **Source**: NYC Taxi & Limousine Commission (TLC)
- **URL**: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **Format**: Apache Parquet
- **Frequency**: Monthly files
- **Coverage**: 2020–present (Jan–Dec yearly, 2026 partial)
- **Records per file**: 1–3 million rows
- **File size**: 20–100 MB compressed

---

## 🤝 Contributing & Course Info

**Course**: CS4109 – Big Data Analytics 

**Assignment**: Assignment 3 – Real-Time Streaming Analytics

**Learning Outcomes**:
- Design and implement Kafka pipelines
- Develop real-time aggregation logic
- Create multi-protocol data visualization
- Manage distributed systems and monitoring
- Optimize for streaming throughput and latency

---

## 📝 License & Data Attribution

**Code**: Educational use

**Data**: 
- NYC Yellow Taxi data provided by NYC Taxi & Limousine Commission
- Public dataset: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Attribution required per TLC guidelines

---

## 📞 Support & Debugging

### Useful Commands Reference

```bash
# Check all services
docker-compose ps -a

# View real-time logs
docker-compose logs -f

# Check Kafka broker health
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# List consumer groups
docker exec kafka kafka-consumer-groups --list --bootstrap-server localhost:9092

# Monitor system resources
docker stats

# Python debugging
python -c "import kafka; print(kafka.__version__)"
python -c "import sys; print(sys.version)"

# Network diagnostics
netstat -tulpn 2>/dev/null | grep -E '9092|2181|5050'   # Linux
netstat -ano | findstr "9092 2181 5050"                 # Windows
```

### Log Files Location

- **Producer logs**: `./producer.log`
- **Consumer logs**: `./consumer.log`
- **Analytics output**: `./analytics_output.log`
- **Docker logs**: `docker-compose logs [service]`

---

## 🚀 Quick Start (TL;DR)

```bash
# 1. Prerequisites
python --version       # 3.9+
docker --version       # 20.10+

# 2. Setup (5 minutes)
pip install -r requirements.txt
docker-compose up -d
python data/download_taxi_data.py

# 3. Run (3 terminals)
python consumer.py                    # Terminal 1
python producer.py                    # Terminal 2
open http://localhost:5050            # Terminal 3 (browser)

# 4. Monitor
docker-compose ps                     # Check services
docker-compose logs -f kafka          # View Kafka logs
```

---

**Last Updated**: October 2024  
**Version**: 1.0.0  
**Status**: Production Ready
```bash
docker-compose down -v   # stop and remove volumes
```
