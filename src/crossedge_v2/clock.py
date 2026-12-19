"""UTC clock health monitoring through unauthenticated public NTP queries.

Only the standard NTP client/server exchange is implemented. No system clock
is modified; measured offsets are recorded in SQLite and surfaced as warnings
when they exceed the configured threshold.
"""

from __future__ import annotations

import asyncio
import math
import socket
import struct
import time
from dataclasses import dataclass
from typing import Any, Callable

from .timeutil import now_utc, parse_utc

NTP_PORT = 123
NTP_PACKET_SIZE = 48
NTP_EPOCH_OFFSET = 2208988800  # seconds from 1900-01-01 to 1970-01-01


class NtpError(RuntimeError):
    """An NTP server was unreachable or returned an invalid response."""


@dataclass(frozen=True)
class ClockCheckResult:
    checked_at: Any
    server: str | None
    offset_ms: float | None
    round_trip_ms: float | None
    threshold_ms: float
    exceeds_threshold: bool
    reachable: bool
    error: str | None = None


def compute_ntp_offset(t0: float, t1: float, t2: float, t3: float) -> tuple[float, float]:
    """Return ``(offset_ms, round_trip_ms)`` from NTP timestamps in seconds.

    offset = ((t1 - t0) + (t2 - t3)) / 2
    round trip = (t3 - t0) - (t2 - t1)
    """
    values = (t0, t1, t2, t3)
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in values):
        raise NtpError("NTP timestamps must be numeric")
    if not all(math.isfinite(float(v)) for v in values):
        raise NtpError("NTP timestamps must be finite")
    offset_seconds = ((t1 - t0) + (t2 - t3)) / 2.0
    rtt_seconds = (t3 - t0) - (t2 - t1)
    if rtt_seconds < 0:
        raise NtpError(f"negative NTP round-trip time: {rtt_seconds}")
    return offset_seconds * 1000.0, rtt_seconds * 1000.0


def _ntp_to_epoch_seconds(seconds: int, fraction: int) -> float:
    return float(seconds - NTP_EPOCH_OFFSET) + (float(fraction) / 2.0 ** 32)


def encode_ntp_request(send_time: float | None = None) -> bytes:
    """Encode a 48-byte NTP client request (LI=0, VN=3, mode=3)."""
    when = time.time() if send_time is None else float(send_time)
    if not math.isfinite(when):
        raise NtpError("invalid NTP request timestamp")
    seconds_float = when + NTP_EPOCH_OFFSET
    seconds = int(seconds_float)
    fraction = int((seconds_float - seconds) * 2.0 ** 32)
    packet = bytearray(NTP_PACKET_SIZE)
    packet[0] = 0x1B  # LI=0, VN=3, Mode=3 (client)
    struct.pack_into("!II", packet, 40, seconds & 0xFFFFFFFF, fraction & 0xFFFFFFFF)
    return bytes(packet)


def decode_ntp_response(data: bytes, t0: float, t3: float) -> tuple[float, float]:
    """Decode a server NTP response and return ``(offset_ms, rtt_ms)``.

    The mode must be server (4) and stratum must be non-zero. Receive (t1) and
    transmit (t2) timestamps come from bytes 32..48 of the response.
    """
    if not isinstance(data, (bytes, bytearray)):
        raise NtpError("NTP response must be bytes")
    if len(data) < NTP_PACKET_SIZE:
        raise NtpError(f"NTP response too short: {len(data)} bytes")
    first = data[0]
    mode = first & 0x07
    if mode != 4:
        raise NtpError(f"NTP response has wrong mode: {mode} (expected 4/server)")
    stratum = data[1]
    if stratum == 0:
        raise NtpError("NTP response has stratum 0 (kiss-o'-death or unsynchronized)")
    receive_sec, receive_frac = struct.unpack("!II", bytes(data[32:40]))
    transmit_sec, transmit_frac = struct.unpack("!II", bytes(data[40:48]))
    if receive_sec == 0 or transmit_sec == 0:
        raise NtpError("NTP response has zero receive/transmit timestamp")
    t1 = _ntp_to_epoch_seconds(receive_sec, receive_frac)
    t2 = _ntp_to_epoch_seconds(transmit_sec, transmit_frac)
    return compute_ntp_offset(t0, t1, t2, t3)


def query_ntp(server: str, port: int = NTP_PORT, timeout: float = 2.0, *,
              clock: Callable[[], float] = time.time,
              socket_factory: Callable[..., socket.socket] = socket.socket) -> tuple[float, float]:
    """Query one NTP server and return ``(offset_ms, rtt_ms)``.

    Failures are raised as :class:`NtpError`; callers decide how to fall back.
    """
    sock: socket.socket | None = None
    try:
        sock = socket_factory(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(float(timeout))
        request = encode_ntp_request(clock())
        t0 = clock()
        sock.sendto(request, (server, int(port)))
        payload, _ = sock.recvfrom(1024)
        t3 = clock()
        return decode_ntp_response(payload, t0, t3)
    except NtpError:
        raise
    except (OSError, ValueError) as exc:
        raise NtpError(f"{server}:{port}: {type(exc).__name__}: {exc}") from exc
    finally:
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass


class ClockMonitor:
    """Periodically measures public NTP offsets and records every check."""

    def __init__(
        self,
        sqlite_store: Any,
        servers: tuple[str, ...] | list[str],
        *,
        port: int = NTP_PORT,
        timeout_seconds: float = 2.0,
        threshold_ms: float = 250.0,
        interval_seconds: float = 300.0,
        query: Callable[..., tuple[float, float]] = query_ntp,
        clock: Callable[[], Any] = now_utc,
    ):
        if not servers or any(not isinstance(s, str) or not s.strip() for s in servers):
            raise ValueError("ClockMonitor requires at least one NTP server")
        for name, value, allow_zero in (
            ("timeout_seconds", timeout_seconds, False),
            ("threshold_ms", threshold_ms, False),
            ("interval_seconds", interval_seconds, False),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)) \
                    or not math.isfinite(float(value)) or float(value) < 0 \
                    or (not allow_zero and float(value) <= 0):
                raise ValueError(f"{name} must be > 0 and finite")
        if isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
            raise ValueError("port must be an integer in 1..65535")
        self.sqlite_store = sqlite_store
        self.servers = tuple(str(s).strip() for s in servers)
        self.port = int(port)
        self.timeout_seconds = float(timeout_seconds)
        self.threshold_ms = float(threshold_ms)
        self.interval_seconds = float(interval_seconds)
        self.query = query
        self.clock = clock

    def check_once(self) -> ClockCheckResult:
        started_at = parse_utc(self.clock(), field="clock_check_started_at")
        del started_at  # captured to keep clock call sequence explicit
        errors: list[str] = []
        for server in self.servers:
            try:
                offset_ms, rtt_ms = self.query(
                    server, port=self.port, timeout=self.timeout_seconds)
                offset = float(offset_ms)
                rtt = float(rtt_ms)
                if not (math.isfinite(offset) and math.isfinite(rtt)):
                    raise NtpError("non-finite NTP result")
                checked_at = parse_utc(self.clock(), field="checked_at")
                exceeds = abs(offset) > self.threshold_ms
                result = ClockCheckResult(
                    checked_at=checked_at,
                    server=server,
                    offset_ms=offset,
                    round_trip_ms=rtt,
                    threshold_ms=self.threshold_ms,
                    exceeds_threshold=exceeds,
                    reachable=True,
                    error=None,
                )
                self.sqlite_store.record_clock_offset(
                    checked_at=checked_at,
                    server=server,
                    offset_ms=offset,
                    round_trip_ms=rtt,
                    threshold_ms=self.threshold_ms,
                    exceeds_threshold=exceeds,
                    reachable=True,
                    error=None,
                )
                return result
            except Exception as exc:  # each server failure falls through to next
                errors.append(f"{server}: {type(exc).__name__}: {exc}")
        checked_at = parse_utc(self.clock(), field="checked_at")
        error = "; ".join(errors) if errors else "no NTP servers configured"
        result = ClockCheckResult(
            checked_at=checked_at,
            server=None,
            offset_ms=None,
            round_trip_ms=None,
            threshold_ms=self.threshold_ms,
            exceeds_threshold=False,
            reachable=False,
            error=error,
        )
        self.sqlite_store.record_clock_offset(
            checked_at=checked_at,
            server=None,
            offset_ms=None,
            round_trip_ms=None,
            threshold_ms=self.threshold_ms,
            exceeds_threshold=False,
            reachable=False,
            error=error,
        )
        return result

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            await asyncio.to_thread(self.check_once)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.interval_seconds)
            except asyncio.TimeoutError:
                pass


__all__ = [
    "ClockCheckResult",
    "ClockMonitor",
    "NtpError",
    "compute_ntp_offset",
    "decode_ntp_response",
    "encode_ntp_request",
    "query_ntp",
]
