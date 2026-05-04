import json
import os
import csv

import requests
from confluent_kafka import Producer

DATA_URL = "https://raw.githubusercontent.com/mwaskom/seaborn-data/master/tips.csv"
TOPIC = os.getenv("KAFKA_TOPIC", "tips")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")


def main():
    response = requests.get(DATA_URL, timeout=30, stream=True)
    response.raise_for_status()
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "acks": "all",
            "max.in.flight.requests.per.connection": 1,
            "retries": 1000000,
        }
    )

    sent_records = 0
    lines = response.iter_lines(decode_unicode=True)
    reader = csv.DictReader(line for line in lines if line)

    for row_number, row in enumerate(reader, start=1):
        producer.produce(
            TOPIC,
            key=str(row_number),
            value=json.dumps(row),
            callback=delivery_report,
        )
        producer.poll(0)
        sent_records += 1

    producer.flush()
    print(f"Sent {sent_records} records to topic '{TOPIC}'")


if __name__ == "__main__":
    main()
