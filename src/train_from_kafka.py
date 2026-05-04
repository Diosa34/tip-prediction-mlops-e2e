import json
import os
from pathlib import Path
from typing import Any, Dict

import joblib
import numpy as np
import pandas as pd
from confluent_kafka import Consumer
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import FloatTensorType, Int64TensorType, StringTensorType
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import LinearRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

TOPIC = os.getenv("KAFKA_TOPIC", "tips")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "tips-trainer")
MODEL_DIR = Path(os.getenv("MODEL_DIR", "artifacts"))
MODEL_DIR.mkdir(parents=True, exist_ok=True)

MODEL_JOBLIB_PATH = MODEL_DIR / "model.joblib"
MODEL_ONNX_PATH = MODEL_DIR / "model.onnx"

FEATURES = ["total_bill", "sex", "smoker", "day", "time", "size"]
TARGET = "tip"


def normalize_record(payload: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "total_bill": np.float32(payload["total_bill"]),
        "sex": str(payload["sex"]),
        "smoker": str(payload["smoker"]),
        "day": str(payload["day"]),
        "time": str(payload["time"]),
        "size": np.int64(payload["size"]),
        "tip": np.float32(payload["tip"]),
    }


def consume_all_records(max_empty_polls: int = 3) -> pd.DataFrame:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    consumer.subscribe([TOPIC])

    records = []
    empty_polls = 0
    try:
        while True:
            msg = consumer.poll(timeout=5.0)
            if msg is None:
                # Stop after topic becomes idle for a while.
                empty_polls += 1
                if empty_polls >= max_empty_polls:
                    break
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            # Process one Kafka message at a time and commit offset only
            # after successful parsing/validation of that message.
            payload = json.loads(msg.value().decode("utf-8"))
            normalized = normalize_record(payload)
            records.append(normalized)
            consumer.store_offsets(msg)
            consumer.commit(asynchronous=False)
            empty_polls = 0
    finally:
        consumer.close()

    return pd.DataFrame(records)


def build_pipeline() -> Pipeline:
    numeric_features = ["total_bill", "size"]
    categorical_features = ["sex", "smoker", "day", "time"]

    preprocessor = ColumnTransformer(
        transformers=[
            ("num", "passthrough", numeric_features),
            ("cat", OneHotEncoder(handle_unknown="ignore"), categorical_features),
        ]
    )

    model = Pipeline(
        steps=[
            ("preprocessor", preprocessor),
            ("regressor", LinearRegression()),
        ]
    )
    return model


def export_to_onnx(model: Pipeline):
    initial_types = [
        ("total_bill", FloatTensorType([None, 1])),
        ("sex", StringTensorType([None, 1])),
        ("smoker", StringTensorType([None, 1])),
        ("day", StringTensorType([None, 1])),
        ("time", StringTensorType([None, 1])),
        ("size", Int64TensorType([None, 1])),
    ]
    onnx_model = convert_sklearn(model, initial_types=initial_types)
    with open(MODEL_ONNX_PATH, "wb") as f:
        f.write(onnx_model.SerializeToString())


def main():
    df = consume_all_records()
    if df.empty:
        raise RuntimeError("No records were consumed from Kafka.")

    X = df[FEATURES]
    y = df[TARGET].astype(np.float32)

    model = build_pipeline()
    model.fit(X, y)

    joblib.dump(model, MODEL_JOBLIB_PATH)
    export_to_onnx(model)

    print(f"Trained on {len(df)} records from topic '{TOPIC}'")
    print(f"Saved sklearn model to: {MODEL_JOBLIB_PATH}")
    print(f"Saved ONNX model to: {MODEL_ONNX_PATH}")


if __name__ == "__main__":
    main()
