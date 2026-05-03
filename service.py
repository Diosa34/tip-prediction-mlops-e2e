from __future__ import annotations

from pathlib import Path
from typing import List

import bentoml
import numpy as np
import onnxruntime as ort
from pydantic import BaseModel, Field
from prometheus_client import Counter, Histogram

MODEL_PATH = Path("artifacts/model.onnx")

REQUEST_COUNT = Counter(
    "tip_predict_requests_total",
    "Total number of prediction requests",
)
REQUEST_LATENCY = Histogram(
    "tip_predict_request_latency_seconds",
    "Prediction request latency",
)


class TipRecord(BaseModel):
    total_bill: float = Field(..., ge=0)
    sex: str
    smoker: str
    day: str
    time: str
    size: int = Field(..., ge=1)


class PredictRequest(BaseModel):
    records: List[TipRecord]


@bentoml.service(name="tip-regression-onnx")
class TipService:
    def __init__(self) -> None:
        if not MODEL_PATH.exists():
            raise FileNotFoundError(
                f"ONNX model not found at '{MODEL_PATH}'. Train the model first."
            )
        self.session = ort.InferenceSession(str(MODEL_PATH), providers=["CPUExecutionProvider"])
        self.output_name = self.session.get_outputs()[0].name

    @bentoml.api(route="/predict")
    def predict(self, payload: PredictRequest) -> dict:
        REQUEST_COUNT.inc()
        with REQUEST_LATENCY.time():
            records = payload.records
            if not records:
                return {"predictions": []}

            feed = {
                "total_bill": np.array([[r.total_bill] for r in records], dtype=np.float32),
                "sex": np.array([[r.sex] for r in records], dtype=object),
                "smoker": np.array([[r.smoker] for r in records], dtype=object),
                "day": np.array([[r.day] for r in records], dtype=object),
                "time": np.array([[r.time] for r in records], dtype=object),
                "size": np.array([[r.size] for r in records], dtype=np.int64),
            }
            preds = self.session.run([self.output_name], feed)[0].ravel().tolist()
            return {"predictions": preds}

