# ENGR 5785G — Assignment 1: Real-Time Streaming with Apache Kafka

## Overview

A complete real-time streaming pipeline that reads rows from the **UCI Air Quality dataset**, streams them through **Apache Kafka**, applies an offline-trained **Random Forest** model via the **Faust Streams API**, and prints live CO concentration predictions to the console.

---

## Dataset

| Detail | Value |
|---|---|
| **Name** | Air Quality — UCI Machine Learning Repository |
| **Source** | https://archive.ics.uci.edu/dataset/360/air+quality |
| **Records** | 9,358 hourly readings |
| **ML Task** | Regression — predict hourly CO concentration (mg/m³) |
| **Features used** | Hour, Temperature, RelativeHumidity, NMHC\_GT, NOx\_GT, NO2\_GT, Benzene\_GT |
| **Target** | CO\_GT (carbon monoxide ground truth sensor reading) |

> The file `data/air_quality.csv` included in this repo is a synthetic replica of the UCI dataset with the same statistical structure, generated with `numpy.random.seed(42)` for reproducibility. To use the real dataset, download the CSV from the link above and replace `data/air_quality.csv` (column names must match).

---

## Streams Library Used

**Faust** (`faust-streaming`) — the Python-native Streams API equivalent to Apache Kafka Streams (JVM).

- Uses `@app.agent(raw_topic)` — **not** a plain consumer loop
- Faust manages offset commits, consumer groups, and concurrency internally
- Topology: `raw-data topic → Faust agent → ML inference → predictions topic`

---

## Architecture

```
┌─────────────────┐      raw-data topic      ┌──────────────────────┐      predictions topic     ┌──────────────────┐
│  producer.py    │ ───────────────────────► │ streams_processor.py │ ────────────────────────► │  consumer.py     │
│                 │    JSON @ ~1 row/sec      │  (Faust Streams API) │    JSON predictions        │                  │
│ Reads CSV rows  │                           │  Loads RF model      │                            │ Prints live to   │
│ Publishes JSON  │                           │  Runs inference      │                            │ console          │
└─────────────────┘                           └──────────────────────┘                            └──────────────────┘
```

---

## ML Model Performance

| Metric | Value |
|---|---|
| Algorithm | Random Forest Regressor (100 trees) |
| Train / Test split | 80% / 20% |
| MAE | **0.4135 mg/m³** |
| RMSE | ~0.52 mg/m³ |
| R² | **0.5265** |
| Accuracy (within ±0.5 mg/m³) | **66.5%** |

The model is trained offline by `train_model.py`, saved as `model/co_predictor.joblib`, and loaded once at startup inside `streams_processor.py`.

---

## Project Structure

```
kafka_streaming/
├── producer.py             # Component 1 – publishes CSV rows to raw-data
├── streams_processor.py    # Component 2 – Faust agent with ML inference
├── consumer.py             # Component 3 – prints predictions live
├── train_model.py          # Offline training script
├── data/
│   └── air_quality.csv     # Dataset (9,358 rows)
├── model/
│   └── co_predictor.joblib # Trained model bundle (model + scaler + feature list)
├── docker-compose.yml      # Local Kafka broker (KRaft, no ZooKeeper)
├── requirements.txt
└── README.md
```

---

## Setup & Run

### Prerequisites

- Python 3.10+
- Docker & Docker Compose (for local Kafka)
- OR a Confluent Cloud account (see Cloud section below)

### Step 1 — Install Python dependencies

```bash
pip install -r requirements.txt
```

### Step 2 — Start Kafka locally

```bash
docker compose up -d
```

Wait ~15 seconds for the broker to be ready. Verify:

```bash
docker exec broker kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Optional: open the Kafka UI at http://localhost:8080 to watch topics fill up.

### Step 3 — Train the model (already done, skip if `model/co_predictor.joblib` exists)

```bash
python train_model.py
```

### Step 4 — Open three terminals side-by-side

**Terminal 1 — Output Consumer** (start first so it's ready to receive)

```bash
python consumer.py
```

**Terminal 2 — Faust Streams Processor**

```bash
faust -A streams_processor worker -l info
```

Wait until you see `[Processor] Model loaded from …` in the output.

**Terminal 3 — Producer**

```bash
python producer.py
```

You should immediately see predictions printing in Terminal 1.

---

## Using Confluent Cloud (instead of local Docker)

Set the following environment variables before running any component:

```bash
export KAFKA_BOOTSTRAP_SERVERS="pkc-xxxxx.us-east-2.aws.confluent.cloud:9092"
export KAFKA_API_KEY="your_api_key"
export KAFKA_API_SECRET="your_api_secret"
```

Then uncomment the `broker_credentials` / `security_protocol` blocks in each script.

---

## Example Console Output

**Terminal 3 — Producer**
```
[Producer] row=00001 | Temp=  9.84°C | NOx= 98.23 | CO_actual=1.847 mg/m³  → sent to 'raw-data'
[Producer] row=00002 | Temp= 10.41°C | NOx= 85.61 | CO_actual=1.693 mg/m³  → sent to 'raw-data'
```

**Terminal 2 — Streams Processor**
```
[Processor] row=00001 | Temp=  9.84°C | CO_pred=1.812 | CO_actual=1.847 | err=0.035 mg/m³
[Processor] row=00002 | Temp= 10.41°C | CO_pred=1.701 | CO_actual=1.693 | err=0.008 mg/m³
```

**Terminal 1 — Consumer**
```
[00001]  row=    1  Hour=00:00  Temp=  9.84°C  │  CO predicted=1.812 mg/m³  CO actual=1.847 mg/m³  err=0.035  ✔ GOOD
[00002]  row=    2  Hour=01:00  Temp= 10.41°C  │  CO predicted=1.701 mg/m³  CO actual=1.693 mg/m³  err=0.008  ✔ GOOD
```

---

## Video Demo

> https://drive.google.com/file/d/1XE8NqIbPU70edqnB47gH0Y3AooLIGU4a/view?usp=drive_link

The video shows all three terminals open side-by-side:
1. Consumer printing live predictions
2. Faust processor logging each inference
3. Producer streaming rows at ~1/second

---

## Dependency File

See `requirements.txt`.
