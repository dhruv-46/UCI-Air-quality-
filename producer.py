"""
producer.py
-----------
Reads rows from data/air_quality.csv and publishes each one as a JSON
message to the Kafka topic 'raw-data' at ~1 row/second.

Usage:
    python producer.py
"""

import csv
import json
import time
import os
from kafka import KafkaProducer

# ── Kafka connection ──────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_RAW         = "raw-data"
DELAY_SECONDS     = 1.0          # ~1 row/second as required by assignment

# ── Producer setup ────────────────────────────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    # For Confluent Cloud add:
    # security_protocol="SASL_SSL",
    # sasl_mechanism="PLAIN",
    # sasl_plain_username=os.getenv("KAFKA_API_KEY"),
    # sasl_plain_password=os.getenv("KAFKA_API_SECRET"),
)

DATA_FILE = os.path.join(os.path.dirname(__file__), "data", "air_quality.csv")


def stream_dataset():
    """Read CSV row by row and publish each row as a Kafka event."""
    with open(DATA_FILE, newline="") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=1):
            # Cast numeric fields
            message = {
                "row_id":           i,
                "Hour":             int(row["Hour"]),
                "Temperature":      float(row["Temperature"]),
                "RelativeHumidity": float(row["RelativeHumidity"]),
                "NMHC_GT":          float(row["NMHC_GT"]),
                "NOx_GT":           float(row["NOx_GT"]),
                "NO2_GT":           float(row["NO2_GT"]),
                "Benzene_GT":       float(row["Benzene_GT"]),
                "CO_GT":            float(row["CO_GT"]),   # actual value (ground truth)
            }

            future = producer.send(TOPIC_RAW, value=message)
            future.get(timeout=10)                        # block until confirmed

            print(
                f"[Producer] row={i:05d} | "
                f"Temp={message['Temperature']:6.2f}°C | "
                f"NOx={message['NOx_GT']:7.2f} | "
                f"CO_actual={message['CO_GT']:.3f} mg/m³  → sent to '{TOPIC_RAW}'"
            )
            time.sleep(DELAY_SECONDS)

    producer.flush()
    print("[Producer] Done — all rows published.")


if __name__ == "__main__":
    print(f"[Producer] Starting. Publishing to '{TOPIC_RAW}' at {BOOTSTRAP_SERVERS}")
    stream_dataset()
