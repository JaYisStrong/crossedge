from __future__ import annotations

import asyncio
import json
import struct
from datetime import timedelta

import pytest

from crossedge_v2.clock import (
    ClockCheckResult,
    ClockMonitor,
    NtpError,
    compute_ntp_offset,
    decode_ntp_response,
)
from crossedge_v2.holdout import HoldoutGuard
from crossedge_v2.storage import SQLiteStore, storage_paths
from crossedge_v2.timeutil import format_utc, parse_utc

T0 = parse_utc("2026-12-19T10:00:00.000Z")
NTP_EPOCH_DELTA = 2208988800


def _guard(tmp_path) -> HoldoutGuard:
    path = tmp_path / "holdout.json"
    path.write_text(json.dumps({
        "dataset": "test", "holdout_start": "2026-11-01",
        "holdout_end": "2026-11-03",
        "dates": ["2026-11-01", "2026-11-02", "2026-11-03"],
    }), encoding="utf-8")
    return HoldoutGuard.load(path)


def _ntp_words(epoch_seconds: float) -> tuple[int, int]:
    seconds = int(epoch_seconds)
    fraction = int((epoch_seconds - seconds) * (2 ** 32))
    return seconds + NTP_EPOCH_DELTA, fraction


def test_compute_ntp_offset_standard_formula():
    offset_ms, rtt_ms = compute_ntp_offset(1000.0, 1000.110, 1000.111, 1000.201)
    assert offset_ms == pytest.approx(10.0, abs=1e-6)
    # RTT = (t3 - t0) - (t2 - t1) = 201ms - 1ms = 200ms.
    assert rtt_ms == pytest.approx(200.0, abs=1e-6)


def test_decode_ntp_response_reads_receive_and_transmit_timestamps():
    t0 = 1797681000.000
    t3 = 1797681000.110
    t1 = 1797681000.080
    t2 = 1797681000.090
    words = [0] * 12
    # NTP header is four bytes inside the first 32-bit word:
    # byte 0 = (LI=0, VN=3, mode=4) = 0x1c, byte 1 = stratum 2.
    words[0] = (0x1C << 24) | (2 << 16)
    words[8], words[9] = _ntp_words(t1)
    words[10], words[11] = _ntp_words(t2)
    response = struct.pack("!12I", *words)
    offset_ms, rtt_ms = decode_ntp_response(response, t0, t3)
    assert offset_ms == pytest.approx(30.0, abs=0.05)
    assert rtt_ms == pytest.approx(100.0, abs=0.05)


@pytest.mark.parametrize("data", [
    b"short",
    struct.pack("!12I", *([0] * 12)),                       # mode 0, zero timestamps
    struct.pack("!12I", *([((3 << 3) | 3) << 24] + [0] * 11)),  # client mode
])
def test_decode_ntp_rejects_bad_or_server_mode_packets(data):
    with pytest.raises(NtpError):
        decode_ntp_response(data, 1000.0, 1000.1)


def test_clock_monitor_logs_offsets_and_exceedances(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    db = SQLiteStore(paths.sqlite, guard, initialize=True)
    calls = []

    def fake_query(server, port=123, timeout=2.0):
        calls.append((server, port, timeout))
        return 300.0, 12.5

    times = [T0, T0 + timedelta(milliseconds=30)]
    monitor = ClockMonitor(
        db, servers=("ntp-a.invalid", "ntp-b.invalid"), port=123,
        timeout_seconds=2.0, threshold_ms=250.0, interval_seconds=300.0,
        query=fake_query, clock=lambda: times.pop(0),
    )
    result = monitor.check_once()
    assert isinstance(result, ClockCheckResult)
    assert result.reachable and result.exceeds_threshold
    assert result.offset_ms == 300.0 and result.round_trip_ms == 12.5
    assert result.server == "ntp-a.invalid"
    assert format_utc(result.checked_at) == "2026-12-19T10:00:00.030Z"
    row = db.query(
        "SELECT checked_at, server, offset_ms, round_trip_ms, threshold_ms, "
        "exceeds_threshold, reachable, error FROM clock_offsets")[0]
    assert row["server"] == "ntp-a.invalid"
    assert row["offset_ms"] == 300.0
    assert row["exceeds_threshold"] == 1 and row["reachable"] == 1
    assert row["checked_at"] == "2026-12-19T10:00:00.030Z"
    assert calls == [("ntp-a.invalid", 123, 2.0)]
    db.close()


def test_clock_monitor_falls_back_and_logs_unreachable_without_crashing(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    db = SQLiteStore(paths.sqlite, guard, initialize=True)

    def query_one_ok(server, port=123, timeout=2.0):
        if server == "bad.invalid":
            raise OSError("timeout")
        return -15.0, 4.0

    times = iter([T0 + timedelta(seconds=i) for i in range(10)])
    monitor = ClockMonitor(
        db, servers=("bad.invalid", "good.invalid"), threshold_ms=250.0,
        query=query_one_ok, clock=lambda: next(times),
    )
    good = monitor.check_once()
    assert good.reachable and good.server == "good.invalid"
    assert good.offset_ms == -15.0 and not good.exceeds_threshold

    def always_fail(server, port=123, timeout=2.0):
        raise OSError("no route")

    bad_monitor = ClockMonitor(
        db, servers=("bad.invalid",), threshold_ms=250.0,
        query=always_fail, clock=lambda: next(times),
    )
    bad = bad_monitor.check_once()
    assert not bad.reachable and bad.offset_ms is None
    assert "no route" in (bad.error or "")
    rows = db.query("SELECT server, reachable, offset_ms, error FROM clock_offsets ORDER BY id")
    assert len(rows) == 2
    assert rows[0]["reachable"] == 1 and rows[0]["server"] == "good.invalid"
    assert rows[1]["reachable"] == 0 and "no route" in rows[1]["error"]
    db.close()


def test_clock_monitor_periodic_loop_records_multiple_checks(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    db = SQLiteStore(paths.sqlite, guard, initialize=True)
    calls = []

    def fake_query(server, port=123, timeout=2.0):
        calls.append(server)
        return 1.0, 2.0

    monitor = ClockMonitor(
        db, servers=("ntp.invalid",), threshold_ms=250.0,
        interval_seconds=0.01, query=fake_query,
    )

    async def run_it():
        stop = asyncio.Event()
        task = asyncio.create_task(monitor.run(stop))
        await asyncio.sleep(0.06)
        stop.set()
        await asyncio.wait_for(task, timeout=1.0)

    asyncio.run(run_it())
    assert len(calls) >= 2
    assert db.query("SELECT COUNT(*) AS n FROM clock_offsets")[0]["n"] == len(calls)
    db.close()
