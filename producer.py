"""
producer.py
NYC Taxi Trip Kafka Producer
Reads parquet files from dataset/ and streams records to Kafka topic: taxi_trips
"""

import os
import json
import time
import glob
import traceback
import logging
from datetime import datetime, timezone
import pandas as pd
from kafka import KafkaProducer
import pyarrow.parquet as pq
# CONFIG
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME              = "taxi_trips"
DATASET_FOLDER          = "dataset"
CHUNK_SIZE              = 1000          # rows per pandas chunk
MESSAGE_DELAY           = 0.001         # seconds between messages (simulate real-time)
LOG_EVERY_N             = 5000          # log progress every N messages

# Columns we actually need (saves RAM)
REQUIRED_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
    "fare_amount", "tip_amount", "total_amount",
    "payment_type", "congestion_surcharge", "Airport_fee",
]

# Airport location IDs (JFK=132, LGA=138, EWR=1)
AIRPORT_LOCATION_IDS = {1, 132, 138}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("producer.log"),
    ],
)
logger = logging.getLogger(__name__)
 
 
class SafeCounter:
    def __init__(self, initial=0):
        self.val = initial
 
    def increment(self, n=1):
        self.val += n
 
    @property
    def value(self):
        return self.val


# SERIALIZER
def json_serializer(data: dict) -> bytes:
    return json.dumps(data, default=str).encode("utf-8")


def key_serializer(key) -> bytes:
    return str(key).encode("utf-8")


# DATA CLEANER
def clean_row(row: pd.Series) -> dict | None:
    """Validate and convert a DataFrame row to a clean dict. Returns None if invalid."""
    try:
        fare   = float(row.get("fare_amount", 0) or 0)
        total  = float(row.get("total_amount", 0) or 0)
        dist   = float(row.get("trip_distance", 0) or 0)
        pcount = int(row.get("passenger_count", 1) or 1)

        # Basic sanity checks
        if fare < 0 or total < 0 or dist < 0:
            return None
        if pcount < 0 or pcount > 9:
            return None

        pickup_dt  = row.get("tpep_pickup_datetime")
        dropoff_dt = row.get("tpep_dropoff_datetime")

        pu_id = int(row.get("PULocationID", 0) or 0)
        do_id = int(row.get("DOLocationID", 0) or 0)

        return {
            "vendor_id"     : int(row.get("VendorID", 0) or 0),
            "pickup_dt"     : str(pickup_dt),
            "dropoff_dt"    : str(dropoff_dt),
            "passenger_count": pcount,
            "trip_distance" : round(float(dist), 2),
            "pu_location_id": pu_id,
            "do_location_id": do_id,
            "fare_amount"   : round(float(fare), 2),
            "tip_amount"    : round(float(row.get("tip_amount", 0) or 0), 2),
            "total_amount"  : round(float(total), 2),
            "payment_type"  : int(row.get("payment_type", 0) or 0),
            "congestion_surcharge": round(float(row.get("congestion_surcharge", 0) or 0), 2),
            "airport_fee"   : round(float(row.get("Airport_fee", 0) or 0), 2),
            "is_airport_trip": pu_id in AIRPORT_LOCATION_IDS or do_id in AIRPORT_LOCATION_IDS,
            "ingestion_ts"  : datetime.now(timezone.utc).isoformat(),
        }
    except Exception:
        return None


# MAIN PRODUCER
def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=json_serializer,
        key_serializer=key_serializer,
        batch_size=16384,       # 16 KB batch
        linger_ms=5,            # wait 5ms to batch messages
        compression_type="lz4", # compress batches
        acks="all",             # wait for all replicas
        retries=3,
    )


def get_parquet_files() -> list[str]:
    pattern = os.path.join(DATASET_FOLDER, "**", "*.parquet")
    files = sorted(glob.glob(pattern, recursive=True))
    logger.info(f"Found {len(files)} parquet files")
    return files


def stream_file(producer: KafkaProducer, filepath: str, sent_count: SafeCounter) -> int:
    """Stream a single parquet file to Kafka. Returns number of messages sent."""
    logger.info(f"Streaming file: {filepath}")
    file_sent: int = 0
    file_skipped: int = 0

    try:
        # Read only needed columns to save RAM
        parquet_file = pq.ParquetFile(filepath)
        available_cols = parquet_file.schema.names
        cols_to_read = [str(c) for c in REQUIRED_COLUMNS if c in available_cols]
        
        logger.info(f"  - Columns: {len(cols_to_read)}/{len(REQUIRED_COLUMNS)}")
        
        # Read in full (if file is reasonably sized) or in row groups
        df = parquet_file.read(columns=cols_to_read).to_pandas()
        logger.info(f"  - Total rows found: {len(df):,}")

        for start in range(0, len(df), CHUNK_SIZE):
            chunk = df.iloc[start : start + CHUNK_SIZE]

            for _, row in chunk.iterrows():
                record = clean_row(row)
                if record is None:
                    file_skipped += 1
                    continue

                key = str(record["pu_location_id"])  # route by pickup zone
                producer.send(TOPIC_NAME, key=key, value=record)

                file_sent += 1
                sent_count.increment()
 
                if sent_count.value % LOG_EVERY_N == 0:
                    logger.info(f"Total sent: {sent_count.value:,} messages")
 
                time.sleep(MESSAGE_DELAY)

            producer.flush()  # flush each chunk

    except Exception as e:
        logger.error(f"Error streaming {filepath}: {e}")
        logger.error(traceback.format_exc())

    logger.info(f"  - Sent: {file_sent:,}  Skipped: {file_skipped:,}")
    return file_sent


def main():
    logger.info("=" * 60)
    logger.info("NYC Taxi Kafka Producer Starting")
    logger.info(f"Kafka Broker  : {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"Topic         : {TOPIC_NAME}")
    logger.info(f"Dataset folder: {DATASET_FOLDER}")
    logger.info("=" * 60)

    producer = create_producer()
    files = get_parquet_files()

    if not files:
        logger.error("No parquet files found. Run download_taxi_data.py first.")
        return

    sent_count = SafeCounter(0)
    start_time = time.time()

    for filepath in files:
        stream_file(producer, filepath, sent_count)

    producer.flush()
    producer.close()

    elapsed = time.time() - start_time
    logger.info("=" * 60)
    logger.info(f"DONE. Total messages sent : {sent_count.value:,}")
    logger.info(f"Total time               : {elapsed:.1f}s")
    logger.info(f"Throughput               : {sent_count.value/elapsed:.0f} msg/s")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()