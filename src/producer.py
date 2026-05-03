import json
import os
from io import StringIO

import pandas as pd
import requests
from confluent_kafka import Producer

DATA_URL = "https://raw.githubusercontent.com/mwaskom/seaborn-data/master/tips.csv"
TOPIC = os.getenv("KAFKA_TOPIC", "tips")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")


def main():
    response = requests.get(DATA_URL, timeout=30)
    response.raise_for_status()

    df = pd.read_csv(StringIO(response.text))
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

    for _, row in df.iterrows():
        payload = row.to_dict()
        producer.produce(TOPIC, value=json.dumps(payload), callback=delivery_report)
        producer.poll(0)

    producer.flush()
    print(f"Sent {len(df)} records to topic '{TOPIC}'")


if __name__ == "__main__":
    main()
