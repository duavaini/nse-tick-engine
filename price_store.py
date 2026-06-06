"""
PriceStore
==========
Thread-safe (asyncio-safe) in-memory store for latest tick data.

Design decisions:
  - Plain dict with asyncio.Lock — no external dep, O(1) reads/writes
  - Tracks OHLC per session, volume, and pipeline latency
  - Metrics tracked for benchmarking (latency histogram)
"""

import asyncio
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field, asdict
from typing import Optional


@dataclass
class TickData:
    symbol: str
    price: float
    prev_close: float
    open: float
    high: float
    low: float
    volume: int
    change: float           # absolute
    change_pct: float       # percentage
    last_updated: float     # unix timestamp


class PriceStore:
    # Nifty 50 sampler — realistic prices as of mid-2024
    SYMBOLS: dict[str, float] = {
        "RELIANCE":  2950.0,
        "TCS":       3800.0,
        "HDFCBANK":  1650.0,
        "INFY":      1450.0,
        "ICICIBANK":  1100.0,
        "HINDUNILVR": 2700.0,
        "SBIN":       820.0,
        "BAJFINANCE": 7000.0,
        "KOTAKBANK":  1800.0,
        "LT":         3500.0,
        "AXISBANK":   1100.0,
        "ITC":         450.0,
        "WIPRO":       480.0,
        "HCLTECH":    1350.0,
        "ONGC":        275.0,
    }

    def __init__(self):
        self._lock = asyncio.Lock()
        self._data: dict[str, TickData] = {}
        self._latencies: deque[float] = deque(maxlen=1000)  # rolling window
        self._tick_count: int = 0
        self._start_time: float = time.time()

        # Initialise with base prices
        for symbol, base_price in self.SYMBOLS.items():
            self._data[symbol] = TickData(
                symbol=symbol,
                price=base_price,
                prev_close=base_price,
                open=base_price,
                high=base_price,
                low=base_price,
                volume=0,
                change=0.0,
                change_pct=0.0,
                last_updated=time.time(),
            )

    def update(self, symbol: str, price: float, volume: int, tick_ts: float):
        """
        Called by stream consumer on every tick.
        No lock needed — asyncio is single-threaded; update is synchronous.
        """
        if symbol not in self._data:
            return

        now = time.time()
        latency_ms = (now - tick_ts) * 1000
        self._latencies.append(latency_ms)
        self._tick_count += 1

        d = self._data[symbol]
        d.price = price
        d.volume += volume
        d.high = max(d.high, price)
        d.low = min(d.low, price)
        d.change = round(price - d.prev_close, 2)
        d.change_pct = round((d.change / d.prev_close) * 100, 2)
        d.last_updated = now

    def get(self, symbol: str) -> Optional[dict]:
        d = self._data.get(symbol)
        return asdict(d) if d else None

    def snapshot(self) -> dict[str, dict]:
        return {sym: asdict(d) for sym, d in self._data.items()}

    def metrics(self) -> dict:
        lats = list(self._latencies)
        elapsed = time.time() - self._start_time
        sorted_lats = sorted(lats) if lats else [0]
        n = len(sorted_lats)
        return {
            "total_ticks": self._tick_count,
            "throughput_tps": round(self._tick_count / max(elapsed, 1), 1),
            "latency_ms": {
                "p50": round(sorted_lats[int(n * 0.50)], 2),
                "p95": round(sorted_lats[int(n * 0.95)], 2),
                "p99": round(sorted_lats[int(n * 0.99)], 2),
                "max": round(sorted_lats[-1], 2),
            },
            "uptime_seconds": round(elapsed, 1),
        }
