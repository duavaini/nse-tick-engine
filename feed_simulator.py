"""
FeedSimulator
=============
Simulates an NSE WebSocket tick feed by publishing to Redis Streams.

Real usage: replace this class with the Upstox/Zerodha Kite WebSocket client.
The stream schema is identical — just publish the same fields.

Tick rate: ~200 ticks/sec (realistic NSE intraday volume)
Price model: Geometric Brownian Motion (used in Black-Scholes) — gives
             realistic drift + volatility without look-ahead bias.
"""

import asyncio
import math
import random
import time

import redis.asyncio as aioredis

from app.price_store import PriceStore

STREAM_KEY = "ticks:nse"
STREAM_MAXLEN = 50_000       # keep last 50K ticks in stream (trim older)
TICK_INTERVAL = 0.005        # 5ms between batches → ~200 ticks/sec
BATCH_SIZE = 1               # ticks per batch

# Per-symbol volatility (annualised σ, realistic NSE values)
VOLATILITY: dict[str, float] = {
    "RELIANCE":   0.22,
    "TCS":        0.20,
    "HDFCBANK":   0.25,
    "INFY":       0.24,
    "ICICIBANK":  0.28,
    "HINDUNILVR": 0.18,
    "SBIN":       0.32,
    "BAJFINANCE": 0.35,
    "KOTAKBANK":  0.26,
    "LT":         0.23,
    "AXISBANK":   0.29,
    "ITC":        0.20,
    "WIPRO":      0.26,
    "HCLTECH":    0.22,
    "ONGC":       0.30,
}

# Trading seconds per year (NSE: 6.25 hrs/day × 250 days)
TRADING_SECONDS_PER_YEAR = 6.25 * 3600 * 250


class FeedSimulator:
    def __init__(self, redis: aioredis.Redis, store: PriceStore):
        self._redis = redis
        self._store = store
        self._prices: dict[str, float] = {
            sym: data
            for sym, data in {s: store.get(s)["price"] for s in store.SYMBOLS}.items()
        }

    def _next_price(self, symbol: str, current: float) -> float:
        """
        GBM step: S(t+dt) = S(t) * exp((μ - σ²/2)dt + σ√dt * Z)
        where Z ~ N(0,1), μ = 0 (no drift for simulation)
        """
        sigma = VOLATILITY.get(symbol, 0.25)
        dt = TICK_INTERVAL / TRADING_SECONDS_PER_YEAR
        z = random.gauss(0, 1)
        factor = math.exp((-0.5 * sigma ** 2) * dt + sigma * math.sqrt(dt) * z)
        return round(current * factor, 2)

    async def run(self):
        """Continuously publish ticks to Redis Stream."""
        symbols = list(self._store.SYMBOLS.keys())
        pipe = self._redis.pipeline()

        while True:
            try:
                # Pick a random symbol each tick (realistic — symbols tick independently)
                symbol = random.choice(symbols)
                current_price = self._prices[symbol]
                new_price = self._next_price(symbol, current_price)
                self._prices[symbol] = new_price

                volume = random.randint(10, 500)  # shares traded in this tick

                await self._redis.xadd(
                    STREAM_KEY,
                    {
                        "symbol": symbol,
                        "price": str(new_price),
                        "volume": str(volume),
                        "ts": str(time.time()),
                    },
                    maxlen=STREAM_MAXLEN,
                    approximate=True,   # ~MAXLEN, faster than exact trim
                )

                await asyncio.sleep(TICK_INTERVAL)

            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(0.1)
