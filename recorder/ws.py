"""Resilient public WebSocket reader with explicit gap flags.

Feed-receive delay is not order-acknowledgement latency; this module records
receipt time only. Reconnects, stalls, and malformed frames are logged rather
than hidden, so analysis can exclude those periods.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, Awaitable, Callable

import websockets

FrameHandler = Callable[[Any, str, list[str]], Awaitable[None]]


class FeedClient:
    def __init__(self, name: str, url: str, handler: FrameHandler,
                 subscribe: Any = None, reconnect_base: float = 1.0,
                 reconnect_max: float = 30.0, stall_seconds: float = 15.0,
                 on_gap: Callable[[str, str, str], Awaitable[None]] | None = None):
        self.name = name
        self.url = url
        self.handler = handler
        self.subscribe = subscribe
        self.reconnect_base = reconnect_base
        self.reconnect_max = reconnect_max
        self.stall_seconds = stall_seconds
        self.on_gap = on_gap
        self.frames = 0
        self.gaps = 0

    async def _emit_gap(self, kind: str, detail: str, received_ts: str) -> None:
        self.gaps += 1
        if self.on_gap:
            await self.on_gap(kind, detail, received_ts)

    async def run(self, stop_event: asyncio.Event) -> None:
        attempt = 0
        while not stop_event.is_set():
            try:
                async with websockets.connect(self.url, open_timeout=10,
                                              close_timeout=1) as ws:
                    if self.subscribe is not None:
                        frames = (self.subscribe if isinstance(self.subscribe, list)
                                  else [self.subscribe])
                        for frame in frames:
                            await ws.send(frame if isinstance(frame, str)
                                          else json.dumps(frame))
                    if attempt:
                        await self._emit_gap("reconnect", f"attempt={attempt}",
                                             _now())
                    attempt = 0
                    while not stop_event.is_set():
                        try:
                            msg = await asyncio.wait_for(
                                ws.recv(), timeout=self.stall_seconds)
                        except asyncio.TimeoutError:
                            await self._emit_gap("stall",
                                                 f"no frame in {self.stall_seconds}s",
                                                 _now())
                            continue
                        received = _now()
                        gaps: list[str] = []
                        payload = msg
                        if isinstance(msg, str):
                            try:
                                payload = json.loads(msg)
                            except json.JSONDecodeError:
                                gaps.append("bad_frame")
                        await self.handler(payload, received, gaps)
                        self.frames += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                attempt += 1
                await self._emit_gap("disconnect", f"{type(exc).__name__}: {exc}", _now())
                await asyncio.sleep(min(self.reconnect_base * 2 ** (attempt - 1),
                                        self.reconnect_max))


def _now() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def source_ts_from_ms(value: Any) -> str | None:
    """Convert a venue millisecond timestamp to an ISO UTC string, if valid."""
    if value in (None, "", 0):
        return None
    try:
        from datetime import datetime, timezone
        return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc).isoformat(
            timespec="milliseconds")
    except (TypeError, ValueError):
        return None
