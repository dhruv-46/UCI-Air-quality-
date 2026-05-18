"""
streams_processor.py
--------------------
Faust Streams processor (Python equivalent of Kafka Streams).

Consumes 'raw-data', runs the pre-trained RandomForest model on each
message, and publishes predictions to the 'predictions' topic.

Usage:
    faust -A streams_processor worker -l info

The @app.agent decorator is the Faust Streams API; this is NOT a plain
consumer loop — Faust manages offset commits, concurrency, and state.
"""

import json
import os
import joblib
import numpy as np
import faust

# ── Kafka connection ──────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka://localhost:9092")
TOPIC_RAW         = "raw-data"
TOPIC_PREDICTIONS = "predictions"

# ── Faust app ─────────────────────────────────────────────────────────────────
app = faust.App(
    "air-quality-co-predictor",
    broker=BOOTSTRAP_SERVERS,
    # For Confluent Cloud:
    # broker_credentials=faust.SASLCredentials(
    #     username=os.getenv("KAFKA_API_KEY"),
    #     password=os.getenv("KAFKA_API_SECRET"),
    #     ssl_context=ssl.create_default_context(),
    #     mechanism="PLAIN",
    # ),
    value_serializer="raw",   # we deserialise manually below
)

# ── Faust topic handles ───────────────────────────────────────────────────────
raw_topic         = app.topic(TOPIC_RAW,         value_type=bytes)
predictions_topic = app.topic(TOPIC_PREDICTIONS, value_type=bytes)

# ── Load pre-trained model once at startup ────────────────────────────────────
MODEL_PATH = os.path.join(os.path.dirname(__file__), "model", "co_predictor.joblib")
_bundle = joblib.load(MODEL_PATH)
MODEL    = _bundle["model"]
SCALER   = _bundle["scaler"]
FEATURES = _bundle["features"]   # ordered list used at training time

print(f"[Processor] Model loaded from {MODEL_PATH}  |  features: {FEATURES}")


def predict_co(record: dict) -> float:
    """Extract features, scale, predict CO concentration (mg/m³)."""
    x = np.array([[record[f] for f in FEATURES]], dtype=float)
    x_sc = SCALER.transform(x)
    return float(MODEL.predict(x_sc)[0])


# ── Faust Streams agent ───────────────────────────────────────────────────────
@app.agent(raw_topic)
async def process_stream(stream):
    """
    Core Faust agent — iterates over the raw-data stream.
    For every incoming message it:
      1. Deserialises the JSON payload
      2. Runs ML inference
      3. Publishes a prediction message to the predictions topic
    """
    async for raw_bytes in stream:
        try:
            record = json.loads(raw_bytes)
        except (json.JSONDecodeError, TypeError):
            continue

        co_pred = predict_co(record)

        output = {
            "row_id":           record.get("row_id"),
            "Hour":             record.get("Hour"),
            "Temperature":      record.get("Temperature"),
            "CO_predicted":     round(co_pred, 4),
            "CO_actual":        record.get("CO_GT"),
            "error_mg_m3":      round(abs(co_pred - record.get("CO_GT", co_pred)), 4),
        }

        await predictions_topic.send(value=json.dumps(output).encode())

        print(
            f"[Processor] row={output['row_id']:05d} | "
            f"Temp={output['Temperature']:6.2f}°C | "
            f"CO_pred={output['CO_predicted']:.3f} | "
            f"CO_actual={output['CO_actual']:.3f} | "
            f"err={output['error_mg_m3']:.3f} mg/m³"
        )
