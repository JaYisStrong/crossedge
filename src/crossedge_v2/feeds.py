"""Public WebSocket frame client with reconnects, stall detection, and gap logs.

The client never authenticates and has no order-submission capability. Each
connection uses a caller-provided public WebSocket URL; subscribe frames are
explicit JSON messages. Reconnects use bounded exponential backoff. JSON parse
errors are logged as ``bad_frame`` gaps while the raw frame is still delivered
to the message handler so it can be archived before validation.
"""

from __future__ import annotations

import asyncio
import json
import math
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Iterable

from .timeutil import now_utc, parse_utc


@dataclass
class FeedStats:
    frames_received: int = 0
    bad_frames: int = 0
    stalls: int = 0
    disconnects: int = 0
    connects: int = 0


MessageHandler = Callable[[Any, Any, tuple[str, ...]], Awaitable[None]]
GapHandler = Callable[[str, str, Any], Awaitable[None]]


async def _noop_gap(kind: str, detail: str, received: Any) -> None:
    return None


class FeedClient:
    """Reconnect-aware public WebSocket subscription client."""

    def __init__(
        self,
        name: str,
        url: str,
        on_message: MessageHandler,
        *,
        on_gap: GapHandler | None = None,
        subscribe: Iterable[Any] | None = None,
        stall_seconds: float = 15.0,
        reconnect_base_seconds: float = 1.0,
        reconnect_max_seconds: float = 60.0,
        ping_interval: float | None = 20.0,
        ping_timeout: float | None = 20.0,
        clock: Callable[[], Any] = now_utc,
        connect: Callable[[str], Any] | None = None,
    ):
        if not isinstance(name, str) or not name.strip():
            raise ValueError("FeedClient name must be a non-empty string")
        if not isinstance(url, str) or not url.startswith(("ws://", "wss://")):
            raise ValueError("FeedClient url must be a public ws:// or wss:// URL")
        if not callable(on_message):
            raise ValueError("on_message must be callable")
        if on_gap is not None and not callable(on_gap):
            raise ValueError("on_gap must be callable when provided")
        for field_name, value in (
            ("stall_seconds", stall_seconds),
            ("reconnect_base_seconds", reconnect_base_seconds),
            ("reconnect_max_seconds", reconnect_max_seconds),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)) \
                    or not math.isfinite(float(value)) or float(value) <= 0:
                raise ValueError(f"{field_name} must be a positive finite number")
        if reconnect_base_seconds > reconnect_max_seconds:
            raise ValueError("reconnect_base_seconds must be <= reconnect_max_seconds")
        for field_name, value in (
            ("ping_interval", ping_interval),
            ("ping_timeout", ping_timeout),
        ):
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)) \
                    or not math.isfinite(float(value)) or float(value) <= 0:
                raise ValueError(f"{field_name} must be a positive finite number or None")

        if subscribe is not None and isinstance(subscribe, (str, bytes, dict)):
            raise ValueError("subscribe must be an iterable of frame objects/strings")
        self.name = name.strip()
        self.url = url
        self.on_message = on_message
        self.on_gap = on_gap or _noop_gap
        self.subscribe_frames: tuple[str, ...] = tuple(
            self._serialize_subscribe(frame) for frame in (subscribe or ()))
        self.stall_seconds = float(stall_seconds)
        self.reconnect_base_seconds = float(reconnect_base_seconds)
        self.reconnect_max_seconds = float(reconnect_max_seconds)
        self.ping_interval = None if ping_interval is None else float(ping_interval)
        self.ping_timeout = None if ping_timeout is None else float(ping_timeout)
        self.clock = clock
        self.connect = connect if connect is not None else self._default_connect
        self.stats = FeedStats()

    @staticmethod
    def _serialize_subscribe(frame: Any) -> str:
        if isinstance(frame, str):
            if not frame:
                raise ValueError("subscribe frame strings must be non-empty")
            return frame
        if isinstance(frame, (dict, list)):
            return json.dumps(frame, separators=(",", ":"), ensure_ascii=False,
                              allow_nan=False)
        raise TypeError("subscribe frames must be dict/list/str")

    def _default_connect(self, url: str) -> Any:
        import websockets

        try:
            return websockets.connect(
                url,
                ping_interval=self.ping_interval,
                ping_timeout=self.ping_timeout,
                max_size=8 * 1024 * 1024,
                close_timeout=5,
            )
        except TypeError:
            # Older websockets releases do not accept close_timeout here.
            return websockets.connect(
                url, ping_interval=self.ping_interval,
                ping_timeout=self.ping_timeout, max_size=8 * 1024 * 1024)

    async def _gap(self, kind: str, detail: str, received: Any) -> None:
        await self.on_gap(kind, detail, parse_utc(received, field="gap_timestamp"))

    async def _wait_or_stop(self, stop_event: asyncio.Event, seconds: float) -> None:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    async def run(self, stop_event: asyncio.Event) -> None:
        attempt = 0
        while not stop_event.is_set():
            try:
                async with self.connect(self.url) as ws:
                    attempt = 0
                    self.stats.connects += 1
                    for frame in self.subscribe_frames:
                        await ws.send(frame)
                    while not stop_event.is_set():
                        # Bound the wait so a silent socket is detected and
                        # logged as a stall. After a stall the same connection
                        # is polled again; the next timeout logs another gap.
                        try:
                            raw = await asyncio.wait_for(
                                ws.recv(), timeout=self.stall_seconds)
                        except asyncio.TimeoutError:
                            received = parse_utc(self.clock(), field="received_timestamp")
                            self.stats.stalls += 1
                            await self._gap(
                                "stall",
                                f"no frame for {self.stall_seconds:.3f}s "
                                f"(stall threshold)",
                                received)
                            if stop_event.is_set():
                                break
                            continue

                        received = parse_utc(self.clock(), field="received_timestamp")
                        if isinstance(raw, (bytes, bytearray)):
                            try:
                                raw = bytes(raw).decode("utf-8")
                            except UnicodeDecodeError as exc:
                                self.stats.bad_frames += 1
                                await self._gap(
                                    "bad_frame", f"non UTF-8 WebSocket frame: {exc}",
                                    received)
                                await self.on_message(bytes(raw), received,
                                                      ("bad_frame",))
                                if stop_event.is_set():
                                    break
                                continue

                        flags: tuple[str, ...] = ()
                        # Always pass the exact received text frame to the
                        # handler so raw-first storage preserves original
                        # bytes/whitespace/key order before any parsing.
                        payload = raw
                        if isinstance(raw, str):
                            try:
                                json.loads(raw)
                            except json.JSONDecodeError as exc:
                                # Preserve the malformed raw text by passing it
                                # through with an explicit bad_frame flag.
                                self.stats.bad_frames += 1
                                await self._gap(
                                    "bad_frame", f"invalid JSON frame: {exc}",
                                    received)
                                flags = ("bad_frame",)
                        else:
                            flags = ("bad_frame",)
                        self.stats.frames_received += 1
                        await self.on_message(payload, received, flags)
                        if stop_event.is_set():
                            break
                    if stop_event.is_set():
                        break
                if stop_event.is_set():
                    break
                # Context exited without an exception while still running:
                # treat it as a clean server-side close and reconnect.
                raise ConnectionError("connection closed by peer")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if stop_event.is_set():
                    break
                attempt += 1
                delay = min(
                    self.reconnect_base_seconds * (2 ** (attempt - 1)),
                    self.reconnect_max_seconds,
                )
                self.stats.disconnects += 1
                try:
                    received = parse_utc(self.clock(), field="received_timestamp")
                except Exception:
                    received = parse_utc(now_utc(), field="received_timestamp")
                await self._gap(
                    "disconnect",
                    f"{type(exc).__name__}: {exc}; attempt {attempt}; "
                    f"backoff {delay:.3f}s",
                    received)
                if stop_event.is_set():
                    break
                await self._wait_or_stop(stop_event, delay)
                continue


__all__ = ["FeedClient", "FeedStats"]
