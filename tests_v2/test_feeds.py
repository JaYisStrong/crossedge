from __future__ import annotations

import asyncio
import json
from datetime import timedelta

import pytest

from crossedge_v2.feeds import FeedClient
from crossedge_v2.timeutil import parse_utc

T0 = parse_utc("2026-12-19T10:00:00.000Z")


class FakeWS:
    def __init__(self, frames, sent):
        self.frames = list(frames)
        self.sent = sent

    async def send(self, text):
        self.sent.append(text)

    async def recv(self):
        if not self.frames:
            raise ConnectionError("socket closed")
        item = self.frames.pop(0)
        if isinstance(item, BaseException):
            raise item
        if isinstance(item, float):
            await asyncio.sleep(item)
            raise ConnectionError("stalled socket")
        return item


class ScriptedConnector:
    def __init__(self, script):
        self.script = list(script)
        self.attempts = 0
        self.sent = []

    def __call__(self, url):
        return self

    async def __aenter__(self):
        if not self.script:
            raise AssertionError("unexpected extra connection attempt")
        self.attempts += 1
        item = self.script.pop(0)
        if isinstance(item, BaseException):
            raise item
        frames = item["frames"]
        return FakeWS(frames, self.sent)

    async def __aexit__(self, exc_type, exc, tb):
        return False


def test_feed_client_reconnects_logs_gaps_preserves_bad_frames_and_stops():
    messages = []
    gaps = []
    ticker1 = {"type": "ticker", "sequence": 1, "product_id": "BTC-USD",
               "price": "100", "best_bid": "99", "best_ask": "101",
               "time": "2026-12-19T10:00:01Z"}
    ticker2 = {"type": "ticker", "sequence": 2, "product_id": "BTC-USD",
               "price": "101", "best_bid": "100", "best_ask": "102",
               "time": "2026-12-19T10:00:02Z"}
    script = [
        OSError("connect refused"),
        {"frames": [json.dumps(ticker1), "{bad-json",
                    ConnectionError("dropped")]},
        {"frames": [json.dumps(ticker2)]},
    ]
    connector = ScriptedConnector(script)
    clock_iter = iter([T0 + timedelta(milliseconds=i) for i in range(50)])

    async def run_it():
        stop = asyncio.Event()

        async def on_message(raw_text, received, flags):
            messages.append((raw_text, received, flags))
            try:
                parsed = json.loads(raw_text)
            except (json.JSONDecodeError, TypeError):
                parsed = None
            if isinstance(parsed, dict) and parsed.get("sequence") == 2:
                stop.set()

        async def on_gap(kind, detail, received):
            gaps.append((kind, detail, received))

        client = FeedClient(
            "coinbase", "wss://example.invalid/coinbase",
            on_message=on_message, on_gap=on_gap,
            subscribe=[{"type": "subscribe", "product_ids": ["BTC-USD"]}],
            stall_seconds=1.0, reconnect_base_seconds=0.001,
            reconnect_max_seconds=0.005, clock=lambda: next(clock_iter),
            connect=connector,
        )
        task = asyncio.create_task(client.run(stop))
        await asyncio.wait_for(task, timeout=1.0)

    asyncio.run(run_it())

    assert connector.attempts == 3
    assert len(messages) == 3
    # Valid frames are delivered as the exact original text so raw storage is
    # byte-faithful; parsing occurs inside the raw-first ingestor.
    assert messages[0][0] == json.dumps(ticker1) and messages[0][2] == ()
    assert messages[1][0] == "{bad-json" and messages[1][2] == ("bad_frame",)
    assert messages[2][0] == json.dumps(ticker2) and messages[2][2] == ()
    assert messages[1][1].tzinfo is not None
    kinds = [kind for kind, _, _ in gaps]
    assert kinds.count("disconnect") == 2
    assert "bad_frame" in kinds
    assert any("connect refused" in detail for kind, detail, _ in gaps
               if kind == "disconnect")
    assert len(connector.sent) == 2
    for sent in connector.sent:
        assert json.loads(sent)["type"] == "subscribe"


def test_feed_client_stall_is_logged_and_stop_is_honoured():
    gaps = []
    connector = ScriptedConnector([{"frames": [0.5]}])
    clock_iter = iter([T0 + timedelta(milliseconds=i) for i in range(50)])

    async def run_it():
        stop = asyncio.Event()

        async def on_message(payload, received, flags):
            raise AssertionError("no message should be received")

        async def on_gap(kind, detail, received):
            gaps.append((kind, detail))
            if kind == "stall":
                stop.set()

        client = FeedClient(
            "binance", "wss://example.invalid/binance",
            on_message=on_message, on_gap=on_gap,
            stall_seconds=0.01, reconnect_base_seconds=0.001,
            reconnect_max_seconds=0.002, clock=lambda: next(clock_iter),
            connect=connector,
        )
        await asyncio.wait_for(client.run(stop), timeout=1.0)

    asyncio.run(run_it())
    assert connector.attempts == 1
    assert gaps and gaps[0][0] == "stall"
    assert "0.01" in gaps[0][1] or "stall" in gaps[0][1].lower()


def test_feed_client_keepalive_is_configurable_and_forwarded(monkeypatch):
    import sys
    import types

    calls = []

    class FakeWebsockets:
        @staticmethod
        def connect(url, **kwargs):
            calls.append((url, kwargs))
            if kwargs.get("close_timeout") == 5:
                raise TypeError("unexpected keyword close_timeout")
            return "connection-handle"

    monkeypatch.setitem(sys.modules, "websockets",
                        types.SimpleNamespace(connect=FakeWebsockets.connect))

    async def on_message(payload, received, flags):
        return None

    client = FeedClient(
        "polymarket", "wss://example.invalid/market",
        on_message=on_message, ping_interval=12.5, ping_timeout=7.5,
    )
    assert client.ping_interval == 12.5 and client.ping_timeout == 7.5
    assert client.connect(client.url) == "connection-handle"
    assert len(calls) == 2
    assert calls[0][1]["ping_interval"] == 12.5
    assert calls[0][1]["ping_timeout"] == 7.5
    assert calls[0][1]["max_size"] == 8 * 1024 * 1024
    # Older websockets releases receive the retry without close_timeout.
    assert calls[1][1]["ping_interval"] == 12.5
    assert calls[1][1]["ping_timeout"] == 7.5
    assert calls[1][1]["max_size"] == 8 * 1024 * 1024
    assert "close_timeout" not in calls[1][1]

    for bad in (
        {"ping_interval": 0.0},
        {"ping_interval": -1.0},
        {"ping_interval": float("inf")},
        {"ping_timeout": 0.0},
        {"ping_timeout": -5.0},
        {"ping_interval": True},
    ):
        with pytest.raises(ValueError):
            FeedClient("polymarket", "wss://example.invalid/market",
                       on_message=on_message, **bad)

    disabled = FeedClient(
        "polymarket", "wss://example.invalid/market",
        on_message=on_message, ping_interval=None, ping_timeout=None,
    )
    assert disabled.ping_interval is None and disabled.ping_timeout is None
