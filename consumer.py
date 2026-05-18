"""
consumer.py
-----------
Simple output consumer.  Reads from the 'predictions' topic and prints
each result to the console in a readable, coloured format as it arrives.

Usage:
    python consumer.py
"""

import json
import os
from kafka import KafkaConsumer

# ── Kafka connection ──────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_PREDICTIONS = "predictions"

# ── ANSI colours ─────────────────────────────────────────────────────────────
GREEN  = "\033[32m"
YELLOW = "\033[33m"
RED    = "\033[31m"
CYAN   = "\033[36m"
RESET  = "\033[0m"
BOLD   = "\033[1m"

BANNER = f"""
{BOLD}{CYAN}╔══════════════════════════════════════════════════════╗
║   Air Quality CO Predictor  — Live Predictions Feed  ║
║   Topic: predictions                                 ║
╚══════════════════════════════════════════════════════╝{RESET}
"""

consumer = KafkaConsumer(
    TOPIC_PREDICTIONS,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="latest",           # only new messages
    enable_auto_commit=True,
    group_id="output-consumer-group",
    value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    # For Confluent Cloud add:
    # security_protocol="SASL_SSL",
    # sasl_mechanism="PLAIN",
    # sasl_plain_username=os.getenv("KAFKA_API_KEY"),
    # sasl_plain_password=os.getenv("KAFKA_API_SECRET"),
)


def quality_label(error: float) -> str:
    if error <= 0.3:
        return f"{GREEN}✔ GOOD{RESET}"
    elif error <= 0.7:
        return f"{YELLOW}~ OK{RESET}"
    else:
        return f"{RED}✘ HIGH ERROR{RESET}"


def main():
    print(BANNER)
    print(f"[Consumer] Listening on '{TOPIC_PREDICTIONS}' at {BOOTSTRAP_SERVERS} …\n")

    count = 0
    for msg in consumer:
        pred = msg.value
        count += 1
        label = quality_label(pred.get("error_mg_m3", 99))

        print(
            f"{BOLD}[{count:05d}]{RESET}  "
            f"row={pred.get('row_id','?'):>5}  "
            f"Hour={pred.get('Hour',0):02d}:00  "
            f"Temp={pred.get('Temperature', 0):6.2f}°C  │  "
            f"CO predicted={CYAN}{pred.get('CO_predicted', 0):.3f}{RESET} mg/m³  "
            f"CO actual={pred.get('CO_actual', 0):.3f} mg/m³  "
            f"err={pred.get('error_mg_m3', 0):.3f}  {label}"
        )


if __name__ == "__main__":
    main()
