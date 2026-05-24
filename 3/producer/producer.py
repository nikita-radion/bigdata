import os
import csv
import json
import time
import glob
from kafka import KafkaProducer
from kafka.errors import KafkaError

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "raw_sales")
DATA_DIR = os.environ.get("DATA_DIR", "/data")


def connect_producer(retries=30, delay=3):
    for attempt in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all"
            )
            return producer
        except (KafkaError, OSError):
            time.sleep(delay)
    raise RuntimeError("Cannot connect to Kafka")


def main():
    producer = connect_producer()

    files = sorted(glob.glob(os.path.join(DATA_DIR, "*.csv")))
    if not files:
        raise RuntimeError(f"No CSV files found in {DATA_DIR}")

    global_id = 0
    for filepath in files:
        with open(filepath, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                global_id += 1
                row["global_sale_id"] = str(global_id)
                producer.send(TOPIC, value=row)

    producer.flush()
    producer.close()
    print(f"Sent {global_id} messages to topic '{TOPIC}'")


if __name__ == "__main__":
    main()
