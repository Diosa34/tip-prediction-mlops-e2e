import random

from locust import HttpUser, between, task


class TipApiUser(HttpUser):
    wait_time = between(0.2, 1.0)

    def _generate_record(self):
        total_bill = max(1.0, random.gauss(25.0, 10.0))
        size = max(1, int(round(random.gauss(2.5, 1.0))))

        return {
            "total_bill": round(total_bill, 3),
            "sex": random.choice(["Female", "Male"]),
            "smoker": random.choice(["No", "Yes"]),
            "day": random.choice(["Thur", "Fri", "Sat", "Sun"]),
            "time": random.choice(["Lunch", "Dinner"]),
            "size": size,
        }

    @task
    def predict(self):
        payload = {
            "payload": {
                "records": [self._generate_record()]
            }
        }
        self.client.post("/predict", json=payload)