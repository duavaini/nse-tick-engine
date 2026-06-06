"""
Real-Time Stock Price Aggregator & Alert Engine
================================================
Angel One SDE Intern Project — IIT Ropar

Architecture:
  - Simulated NSE WebSocket feed (swap in real Upstox/Kite API key later)
  - Redis Streams for event ingestion (10K+ events/sec capable)
  - FastAPI backend: REST for alerts CRUD, SSE for real-time push
  - In-memory price store with O(1) lookup
  - Alert engine runs as background task
"""

import asyncio
import json
import random
import time
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from app.alert_engine import AlertEngine
from app.feed_simulator import FeedSimulator
from app.price_store import PriceStore

# ── Startup / shutdown ──────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Init Redis
    app.state.redis = await aioredis.from_url(
        "redis://localhost:6379", decode_responses=True
    )
    app.state.price_store = PriceStore()
    app.state.alert_engine = AlertEngine(app.state.price_store)

    # Start background tasks
    simulator = FeedSimulator(app.state.redis, app.state.price_store)
    consumer_task = asyncio.create_task(
        consume_stream(app.state.redis, app.state.price_store, app.state.alert_engine)
    )
    producer_task = asyncio.create_task(simulator.run())

    yield

    # Cleanup
    producer_task.cancel()
    consumer_task.cancel()
    await app.state.redis.aclose()


app = FastAPI(
    title="Stock Price Aggregator & Alert Engine",
    description="Real-time NSE tick data pipeline with sub-50ms alert delivery",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── Redis Stream consumer ────────────────────────────────────────────────────

STREAM_KEY = "ticks:nse"
CONSUMER_GROUP = "aggregator"
CONSUMER_NAME = "worker-1"

async def consume_stream(redis: aioredis.Redis, store: PriceStore, engine: AlertEngine):
    """
    Reads tick events from Redis Stream, updates price store,
    and runs alert checks. Acks messages after processing.
    """
    # Create consumer group (ignore error if already exists)
    try:
        await redis.xgroup_create(STREAM_KEY, CONSUMER_GROUP, id="0", mkstream=True)
    except Exception:
        pass

    while True:
        try:
            messages = await redis.xreadgroup(
                groupname=CONSUMER_GROUP,
                consumername=CONSUMER_NAME,
                streams={STREAM_KEY: ">"},
                count=100,       # batch size
                block=10,        # ms to block waiting
            )
            if not messages:
                continue

            for stream, entries in messages:
                for msg_id, data in entries:
                    symbol = data["symbol"]
                    price = float(data["price"])
                    volume = int(data["volume"])
                    ts = float(data["ts"])

                    # O(1) update
                    store.update(symbol, price, volume, ts)

                    # Check alerts synchronously (in-memory, <1ms)
                    await engine.check(symbol, price)

                    # Ack so message isn't reprocessed
                    await redis.xack(STREAM_KEY, CONSUMER_GROUP, msg_id)

        except asyncio.CancelledError:
            break
        except Exception as e:
            # Never crash the consumer loop
            await asyncio.sleep(0.1)


# ── REST: Alerts CRUD ────────────────────────────────────────────────────────

class AlertCreate(BaseModel):
    symbol: str
    condition: str          # "above" | "below"
    target_price: float

class AlertResponse(BaseModel):
    alert_id: str
    symbol: str
    condition: str
    target_price: float
    triggered: bool
    created_at: float


@app.post("/alerts", response_model=AlertResponse, status_code=201)
async def create_alert(payload: AlertCreate):
    """Create a price crossing alert. Delivered via SSE within ~50ms."""
    symbol = payload.symbol.upper()
    if symbol not in app.state.price_store.SYMBOLS:
        raise HTTPException(status_code=404, detail=f"Symbol {symbol} not tracked")
    alert = app.state.alert_engine.create(
        symbol=symbol,
        condition=payload.condition,
        target_price=payload.target_price,
    )
    return alert


@app.get("/alerts", response_model=list[AlertResponse])
async def list_alerts():
    return app.state.alert_engine.list_all()


@app.delete("/alerts/{alert_id}", status_code=204)
async def delete_alert(alert_id: str):
    if not app.state.alert_engine.delete(alert_id):
        raise HTTPException(status_code=404, detail="Alert not found")


# ── REST: Price snapshots ────────────────────────────────────────────────────

@app.get("/prices")
async def get_all_prices():
    """Snapshot of latest prices for all tracked symbols."""
    return app.state.price_store.snapshot()


@app.get("/prices/{symbol}")
async def get_price(symbol: str):
    data = app.state.price_store.get(symbol.upper())
    if not data:
        raise HTTPException(status_code=404, detail="Symbol not found")
    return data


# ── SSE: Real-time price stream ───────────────────────────────────────────────

@app.get("/stream/prices")
async def stream_prices():
    """
    Server-Sent Events endpoint.
    Connect once; receive price updates for all symbols in real time.
    Replaces polling — latency from tick ingestion to client: <50ms.
    """
    async def event_generator() -> AsyncGenerator[str, None]:
        last_seen: dict[str, float] = {}
        while True:
            snapshot = app.state.price_store.snapshot()
            for symbol, data in snapshot.items():
                prev = last_seen.get(symbol)
                if prev != data["price"]:
                    last_seen[symbol] = data["price"]
                    yield f"data: {json.dumps({'type': 'price', **data})}\n\n"
            await asyncio.sleep(0.05)   # 50ms poll of in-memory store

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/stream/alerts")
async def stream_alerts():
    """
    SSE endpoint for triggered alerts.
    Clients subscribe here and receive events the moment an alert fires.
    """
    async def event_generator() -> AsyncGenerator[str, None]:
        queue = asyncio.Queue()
        app.state.alert_engine.subscribe(queue)
        try:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=30)
                    yield f"data: {json.dumps(event)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"   # prevent proxy timeouts
        finally:
            app.state.alert_engine.unsubscribe(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ── Health / metrics ──────────────────────────────────────────────────────────

@app.get("/health")
async def health():
    redis_ok = False
    try:
        await app.state.redis.ping()
        redis_ok = True
    except Exception:
        pass
    return {
        "status": "ok" if redis_ok else "degraded",
        "redis": redis_ok,
        "tracked_symbols": len(app.state.price_store.SYMBOLS),
        "active_alerts": app.state.alert_engine.count(),
    }


@app.get("/metrics")
async def metrics():
    """Pipeline throughput and latency stats."""
    return app.state.price_store.metrics()
