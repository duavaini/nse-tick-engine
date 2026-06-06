"""
Tests for AlertEngine
Run: pytest tests/ -v
"""

import asyncio
import pytest
from unittest.mock import MagicMock

from app.alert_engine import AlertEngine


def make_engine():
    store = MagicMock()
    return AlertEngine(store)


# ── CRUD tests ────────────────────────────────────────────────────────────────

def test_create_alert_returns_dict():
    engine = make_engine()
    alert = engine.create("RELIANCE", "above", 3000.0)
    assert alert["symbol"] == "RELIANCE"
    assert alert["condition"] == "above"
    assert alert["target_price"] == 3000.0
    assert alert["triggered"] is False
    assert len(alert["alert_id"]) == 8


def test_create_alert_invalid_condition():
    engine = make_engine()
    with pytest.raises(ValueError):
        engine.create("RELIANCE", "sideways", 3000.0)


def test_delete_alert():
    engine = make_engine()
    alert = engine.create("TCS", "below", 3500.0)
    assert engine.delete(alert["alert_id"]) is True
    assert engine.count() == 0


def test_delete_nonexistent_alert():
    engine = make_engine()
    assert engine.delete("deadbeef") is False


def test_list_all_returns_sorted():
    engine = make_engine()
    engine.create("INFY", "above", 1500.0)
    engine.create("TCS", "below", 4000.0)
    result = engine.list_all()
    assert len(result) == 2
    # Most recent first
    assert result[0]["created_at"] >= result[1]["created_at"]


# ── Alert evaluation tests ────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_above_alert_fires():
    engine = make_engine()
    fired_events = []

    queue = asyncio.Queue()
    engine.subscribe(queue)
    engine.create("RELIANCE", "above", 3000.0)

    await engine.check("RELIANCE", 3001.0)

    assert not queue.empty()
    event = queue.get_nowait()
    assert event["type"] == "alert_triggered"
    assert event["symbol"] == "RELIANCE"
    assert event["triggered_at_price"] == 3001.0


@pytest.mark.asyncio
async def test_below_alert_fires():
    engine = make_engine()
    queue = asyncio.Queue()
    engine.subscribe(queue)
    engine.create("SBIN", "below", 800.0)

    await engine.check("SBIN", 799.5)

    assert not queue.empty()
    event = queue.get_nowait()
    assert event["condition"] == "below"


@pytest.mark.asyncio
async def test_alert_does_not_fire_twice():
    """One-shot: alert fires once then deactivates."""
    engine = make_engine()
    queue = asyncio.Queue()
    engine.subscribe(queue)
    engine.create("TCS", "above", 3800.0)

    await engine.check("TCS", 3850.0)
    await engine.check("TCS", 3900.0)   # should not fire again

    count = 0
    while not queue.empty():
        queue.get_nowait()
        count += 1
    assert count == 1


@pytest.mark.asyncio
async def test_alert_not_fired_when_condition_not_met():
    engine = make_engine()
    queue = asyncio.Queue()
    engine.subscribe(queue)
    engine.create("INFY", "above", 2000.0)

    await engine.check("INFY", 1800.0)   # price below target

    assert queue.empty()


@pytest.mark.asyncio
async def test_multiple_subscribers_receive_event():
    engine = make_engine()
    q1, q2 = asyncio.Queue(), asyncio.Queue()
    engine.subscribe(q1)
    engine.subscribe(q2)
    engine.create("LT", "above", 3600.0)

    await engine.check("LT", 3700.0)

    assert not q1.empty()
    assert not q2.empty()


# ── PriceStore tests ──────────────────────────────────────────────────────────

def test_price_store_update_and_get():
    import time
    from app.price_store import PriceStore
    store = PriceStore()
    store.update("RELIANCE", 2980.0, 200, time.time())
    data = store.get("RELIANCE")
    assert data["price"] == 2980.0
    assert data["volume"] == 200


def test_price_store_ohlc():
    import time
    from app.price_store import PriceStore
    store = PriceStore()
    store.update("TCS", 4000.0, 100, time.time())
    store.update("TCS", 3700.0, 100, time.time())
    data = store.get("TCS")
    assert data["high"] == 4000.0
    assert data["low"] == 3700.0


def test_price_store_change_pct():
    import time
    from app.price_store import PriceStore
    store = PriceStore()
    base = store.SYMBOLS["SBIN"]
    store.update("SBIN", base * 1.05, 100, time.time())  # +5%
    data = store.get("SBIN")
    assert abs(data["change_pct"] - 5.0) < 0.1
