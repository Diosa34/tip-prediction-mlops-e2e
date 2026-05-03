from locust import HttpUser, between, task


class TipApiUser(HttpUser):
    wait_time = between(0.2, 1.0)

    @task
    def predict(self):
        payload = {
            "payload": {
                "records": [
                    {
                        "total_bill": 16.99,
                        "sex": "Female",
                        "smoker": "No",
                        "day": "Sun",
                        "time": "Dinner",
                        "size": 2,
                    }
                ]
            }
        }
        self.client.post("/predict", json=payload)