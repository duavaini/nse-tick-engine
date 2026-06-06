"""
Load test — simulates concurrent users hitting the API
Run: locust -f tests/locustfile.py --host http://localhost:8000 --users 500 --spawn-rate 50

Expected results on a single core:
  - /prices:         <5ms p95
  - /alerts (POST):  <10ms p95
  - /stream/prices:  SSE connection, first event <50ms
"""

import random
from locust import HttpUser, task, between


SYMBOLS = [
    "RELIANCE", "TCS", "HDFCBANK", "INFY", "ICICIBANK",
    "SBIN", "BAJFINANCE", "KOTAKBANK", "LT", "AXISBANK",
]

BASE_PRICES = {
    "RELIANCE": 2950, "TCS": 3800, "HDFCBANK": 1650, "INFY": 1450,
    "ICICIBANK": 1100, "SBIN": 820, "BAJFINANCE": 7000,
    "KOTAKBANK": 1800, "LT": 3500, "AXISBANK": 1100,
}


class TradingAppUser(HttpUser):
    wait_time = between(0.1, 0.5)

    def on_start(self):
        self.created_alerts = []

    @task(5)
    def get_all_prices(self):
        """Most common operation — dashboard polling."""
        self.client.get("/prices", name="/prices")

    @task(3)
    def get_single_price(self):
        symbol = random.choice(SYMBOLS)
        self.client.get(f"/prices/{symbol}", name="/prices/{symbol}")

    @task(2)
    def create_alert(self):
        symbol = random.choice(SYMBOLS)
        base = BASE_PRICES[symbol]
        condition = random.choice(["above", "below"])
        offset = random.uniform(0.01, 0.05) * base
        target = base + offset if condition == "above" else base - offset

        with self.client.post(
            "/alerts",
            json={"symbol": symbol, "condition": condition, "target_price": round(target, 2)},
            name="/alerts POST",
            catch_response=True,
        ) as resp:
            if resp.status_code == 201:
                self.created_alerts.append(resp.json()["alert_id"])
            else:
                resp.failure(f"Unexpected status {resp.status_code}")

    @task(1)
    def list_alerts(self):
        self.client.get("/alerts", name="/alerts GET")

    @task(1)
    def delete_alert(self):
        if self.created_alerts:
            alert_id = self.created_alerts.pop()
            self.client.delete(f"/alerts/{alert_id}", name="/alerts DELETE")

    @task(1)
    def check_metrics(self):
        self.client.get("/metrics", name="/metrics")
