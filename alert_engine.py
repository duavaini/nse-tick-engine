"""
AlertEngine
===========
In-memory alert evaluation engine.

Design decisions:
  - Alerts indexed by symbol for O(k) check where k = alerts per symbol
  - Triggered alerts fan-out to all SSE subscriber queues (pub-sub)
  - One-shot by default: alert fires once then deactivates (configurable)
  - No Redis dependency — lives in process memory for minimum latency
"""

import time
import uuid
import asyncio
from dataclasses import dataclass, asdict
from collections import defaultdict
from typing import Optional


@dataclass
class Alert:
    alert_id: str
    symbol: str
    condition: str          # "above" | "below"
    target_price: float
    triggered: bool
    created_at: float


class AlertEngine:
    def __init__(self, price_store):
        self._store = price_store
        # symbol → list of Alert
        self._alerts: dict[str, list[Alert]] = defaultdict(list)
        # SSE subscriber queues
        self._subscribers: list[asyncio.Queue] = []

    # ── CRUD ──────────────────────────────────────────────────────────────────

    def create(self, symbol: str, condition: str, target_price: float) -> dict:
        if condition not in ("above", "below"):
            raise ValueError("condition must be 'above' or 'below'")
        alert = Alert(
            alert_id=str(uuid.uuid4())[:8],
            symbol=symbol,
            condition=condition,
            target_price=target_price,
            triggered=False,
            created_at=time.time(),
        )
        self._alerts[symbol].append(alert)
        return asdict(alert)

    def delete(self, alert_id: str) -> bool:
        for symbol, alerts in self._alerts.items():
            for a in alerts:
                if a.alert_id == alert_id:
                    alerts.remove(a)
                    return True
        return False

    def list_all(self) -> list[dict]:
        result = []
        for alerts in self._alerts.values():
            result.extend(asdict(a) for a in alerts)
        return sorted(result, key=lambda x: x["created_at"], reverse=True)

    def count(self) -> int:
        return sum(len(v) for v in self._alerts.values())

    # ── Evaluation ────────────────────────────────────────────────────────────

    async def check(self, symbol: str, price: float):
        """
        Called on every tick for a symbol.
        Evaluates all active alerts for that symbol.
        Fires and deactivates matching alerts.
        """
        alerts = self._alerts.get(symbol, [])
        fired = []

        for alert in alerts:
            if alert.triggered:
                continue
            hit = (
                (alert.condition == "above" and price >= alert.target_price) or
                (alert.condition == "below" and price <= alert.target_price)
            )
            if hit:
                alert.triggered = True
                fired.append(alert)

        for alert in fired:
            event = {
                "type": "alert_triggered",
                "alert_id": alert.alert_id,
                "symbol": symbol,
                "condition": alert.condition,
                "target_price": alert.target_price,
                "triggered_at_price": price,
                "triggered_at": time.time(),
            }
            await self._publish(event)

    # ── Pub-sub for SSE ──────────────────────────────────────────────────────

    def subscribe(self, queue: asyncio.Queue):
        self._subscribers.append(queue)

    def unsubscribe(self, queue: asyncio.Queue):
        self._subscribers.discard(queue) if hasattr(self._subscribers, 'discard') else None
        try:
            self._subscribers.remove(queue)
        except ValueError:
            pass

    async def _publish(self, event: dict):
        for q in list(self._subscribers):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                pass  # slow consumer — drop event, don't block the pipeline
