from __future__ import annotations

import gzip
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from crossedge_v2.holdout import HoldoutGuard
from crossedge_v2.ingest import EventIngestor
from crossedge_v2.schema import (
    FLAG_OUT_OF_ORDER,
    FLAG_SOURCE_TS_MISSING,
    CanonicalEvent,
    DuplicateDetector,
    SchemaError,
    compute_event_id,
)
from crossedge_v2.storage import (
    ParquetEventStore,
    RawArchive,
    SQLiteStore,
    storage_paths,
)
from crossedge_v2.timeutil import format_utc, parse_utc

T0 = parse_utc("2026-12-19T10:00:00.000Z")
T1 = parse_utc("2026-12-19T10:00:01.000Z")


def _guard(tmp_path: Path, start="2026-11-01", end="2026-11-03") -> HoldoutGuard:
    dates = [(datetime(2026, 11, 1, tzinfo=timezone.utc)
              + timedelta(days=i)).date().isoformat()
             for i in range(3)]
    path = tmp_path / "holdout.json"
    path.write_text(json.dumps({
        "dataset": "test", "holdout_start": start, "holdout_end": end,
        "dates": dates, "note": "test holdout",
    }), encoding="utf-8")
    return HoldoutGuard.load(path)


def _paths(tmp_path: Path):
    return storage_paths(tmp_path / "v2data")


class FakeClock:
    def __init__(self, values):
        self.values = list(values)

    def __call__(self):
        return self.values.pop(0)


def _binance_trade(trade_id=1, price="100.0", qty="0.5", ts_ms=1797678600000):
    return {
        "stream": "btcusdt@trade",
        "data": {"e": "trade", "E": ts_ms, "T": ts_ms, "s": "BTCUSDT",
                 "t": trade_id, "p": price, "q": qty, "m": False},
    }


def test_canonical_event_validates_contract_and_rows():
    eid = compute_event_id("binance", "trade", T0, {"p": "100"}, dedupe_key="t1")
    event = CanonicalEvent(
        event_id=eid, source="binance", channel="trade", market_id=None,
        source_timestamp=T0, received_timestamp=T1,
        ingestion_timestamp=T1 + timedelta(milliseconds=5),
        payload={"p": "100"}, data_quality_status="ok")
    row = event.to_row()
    required = {"event_id", "source", "market_id", "source_timestamp",
                "received_timestamp", "ingestion_timestamp", "payload",
                "data_quality_status"}
    assert required <= set(row)
    assert row["payload"] == '{"p":"100"}'
    assert format_utc(row["received_timestamp"]) == "2026-12-19T10:00:01.000Z"
    assert compute_event_id("binance", "trade", T0, {"p": "100"},
                            dedupe_key="t1") == eid
    assert compute_event_id("binance", "trade", T0, {"p": "100"},
                            dedupe_key="t2") != eid

    bad_kwargs = dict(
        event_id=eid, source="binance", channel="trade", market_id=None,
        source_timestamp=T0, received_timestamp=T1,
        ingestion_timestamp=T1, payload={"p": "100"},
        data_quality_status="ok")
    for mutation in (
        {"source": "unknown"}, {"data_quality_status": "great"},
        {"received_timestamp": datetime(2026, 12, 19, 10, 0, 0)},
        {"ingestion_timestamp": T0 - timedelta(seconds=1)},
        {"payload": {"bad": float("nan")}}, {"event_id": ""},
        {"schema_version": 99},
    ):
        with pytest.raises(SchemaError):
            CanonicalEvent(**{**bad_kwargs, **mutation})


def test_duplicate_detector_is_bounded_and_never_drops_raw_by_itself():
    detector = DuplicateDetector(max_entries=2)
    assert detector.is_new("a") is True
    assert detector.is_new("a") is False
    assert detector.is_new("b") is True
    assert detector.is_new("c") is True
    assert detector.is_new("a") is True  # evicted from bounded window
    assert len(detector) == 2


def test_raw_archive_preserves_exact_text_and_partitions_by_date_source_hour(tmp_path):
    guard = _guard(tmp_path)
    paths = _paths(tmp_path)
    archive = RawArchive(paths.raw, guard)
    raw_text = '{"stream":"btcusdt@trade","data":{"p":"1", "q":"2"}}'
    path = archive.write(
        "binance", "trade", raw_text, T1,
        T1 + timedelta(milliseconds=3), gap_flags=["stall"])
    archive.write("binance", "trade", {"p": "3"}, T1 + timedelta(minutes=65),
                  T1 + timedelta(minutes=65), gap_flags=[])
    archive.close()

    assert path == (paths.raw / "date=2026-12-19" / "source=binance" /
                    "binance_2026-12-19T10.jsonl.gz")
    assert path.exists()
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        records = [json.loads(line) for line in fh]
    assert len(records) == 1
    assert records[0]["raw"] == raw_text
    assert records[0]["source"] == "binance"
    assert records[0]["channel"] == "trade"
    assert records[0]["gap_flags"] == ["stall"]
    assert records[0]["received_timestamp"] == "2026-12-19T10:00:01.000Z"
    other = paths.raw / "date=2026-12-19" / "source=binance" / \
        "binance_2026-12-19T11.jsonl.gz"
    assert other.exists()
    with pytest.raises(PermissionError):
        archive.write("binance", "trade", {"p": "1"},
                      parse_utc("2026-11-02T10:00:00Z"),
                      parse_utc("2026-11-02T10:00:00Z"))
    assert not (paths.raw / "date=2026-11-02").exists()


def test_parquet_store_writes_canonical_schema_and_appends_new_parts(tmp_path):
    guard = _guard(tmp_path)
    paths = _paths(tmp_path)
    store = ParquetEventStore(paths.parquet, guard, batch_size=10)
    event1 = CanonicalEvent(
        event_id="e1", source="binance", channel="trade", market_id=None,
        source_timestamp=T0, received_timestamp=T1,
        ingestion_timestamp=T1 + timedelta(milliseconds=1),
        payload={"p": "100"}, data_quality_status="degraded",
        quality_flags=(FLAG_OUT_OF_ORDER,))
    event2 = CanonicalEvent(
        event_id="e2", source="coinbase", channel="ticker", market_id=None,
        source_timestamp=None, received_timestamp=T1,
        ingestion_timestamp=T1 + timedelta(milliseconds=2),
        payload={"price": "101"}, data_quality_status="degraded",
        quality_flags=(FLAG_SOURCE_TS_MISSING,))
    store.add(event1)
    store.add(event2)
    part1 = store.flush()
    assert len(part1) == 2
    binance_file = next(p for p in part1 if "source=binance" in str(p))
    assert binance_file.parent == paths.parquet / "date=2026-12-19" / "source=binance"
    assert "part-" in binance_file.name and binance_file.suffix == ".parquet"

    store.add(event2.__class__(**{
        **event2.__dict__, "event_id": "e3",
        "received_timestamp": T1 + timedelta(seconds=1),
        "ingestion_timestamp": T1 + timedelta(seconds=1, milliseconds=1),
    }))
    part2 = store.flush()
    assert part2 and part1[0] != part2[0]
    files = list((paths.parquet / "date=2026-12-19").glob("source=*/*.parquet"))
    assert len(files) == 3
    # Hive path has source=binance and the file also has a canonical string
    # `source` column; single-file Arrow reads need partitioning disabled.
    table = pq.read_table(binance_file, partitioning=None)
    assert {"event_id", "source", "market_id", "source_timestamp",
            "received_timestamp", "ingestion_timestamp", "payload",
            "data_quality_status"} <= set(table.column_names)
    rows = store.read_rows(date="2026-12-19", source="binance")
    assert [row["event_id"] for row in rows] == ["e1"]
    assert rows[0]["payload"] == {"p": "100"}
    assert rows[0]["source_timestamp"] == T0
    assert rows[0]["quality_flags"] == [FLAG_OUT_OF_ORDER]

    with pytest.raises(PermissionError):
        store.add(event2.__class__(**{
            **event2.__dict__, "event_id": "sealed",
            "received_timestamp": parse_utc("2026-11-02T10:00:00Z"),
            "ingestion_timestamp": parse_utc("2026-11-02T10:00:01Z"),
        }))
    assert not (paths.parquet / "date=2026-11-02").exists()


def test_sqlite_store_creates_required_tables_and_logs_system_records(tmp_path):
    guard = _guard(tmp_path)
    paths = _paths(tmp_path)
    db = SQLiteStore(paths.sqlite, guard)
    db.initialize()
    tables = {row[0] for row in db.query(
        "SELECT name FROM sqlite_master WHERE type='table'")}
    required = {
        "markets", "predictions", "orders", "fills", "positions",
        "settlements", "experiments", "model_versions", "risk_events",
        "decision_logs", "clock_offsets", "feed_gaps", "ingest_rejections",
        "recorder_runs", "recorder_heartbeats",
    }
    assert required <= tables

    offset_id = db.record_clock_offset(
        checked_at=T1, server="time.example.invalid", offset_ms=12.5,
        round_trip_ms=4.0, threshold_ms=250.0, exceeds_threshold=False,
        reachable=True, error=None, raw_json=None)
    assert offset_id > 0
    gap_id = db.record_gap("binance", "stall", "no frame in 15s", T1)
    assert gap_id > 0
    rej_id = db.record_rejection("binance", "trade", T1, "validation: bad",
                                 raw_path="/tmp/x.gz", raw_sha256="abc")
    assert rej_id > 0
    db.start_run("run-1", T1, "v2-test", ["binance"])
    db.heartbeat("run-1", T1 + timedelta(seconds=10), ["binance"], "running")
    db.finish_run("run-1", T1 + timedelta(seconds=20), "stopped",
                  {"binance": 2}, 1, None)
    assert db.query("SELECT offset_ms FROM clock_offsets")[0][0] == 12.5
    assert db.query("SELECT kind FROM feed_gaps")[0][0] == "stall"
    assert db.query("SELECT reason FROM ingest_rejections")[0][0] == \
        "validation: bad"
    assert db.query("SELECT status FROM recorder_runs")[0][0] == "stopped"
    assert db.query("SELECT COUNT(*) FROM recorder_heartbeats")[0][0] == 1
    db.close()


def test_event_ingestor_raw_first_dedupe_flags_and_invalid_handling(tmp_path):
    guard = _guard(tmp_path)
    paths = _paths(tmp_path)
    archive = RawArchive(paths.raw, guard)
    parquet = ParquetEventStore(paths.parquet, guard, batch_size=100)
    db = SQLiteStore(paths.sqlite, guard, initialize=True)
    clock = FakeClock([
        T1 + timedelta(milliseconds=10),
        T1 + timedelta(milliseconds=20),
        T1 + timedelta(milliseconds=30),
        T1 + timedelta(milliseconds=40),
        T1 + timedelta(milliseconds=50),
        T1 + timedelta(milliseconds=60),
        T1 + timedelta(milliseconds=70),
        T1 + timedelta(milliseconds=80),
    ])
    ingestor = EventIngestor(archive, parquet, db, clock=clock)

    msg = _binance_trade(trade_id=1, ts_ms=1797678600000)
    # ts 1797678600000 == 2026-12-19T10:30:00Z? no: use received close to it
    received = parse_utc("2026-12-19T09:50:00.000Z")
    # Easier: trade timestamp is 2026-12-19T09:50:00Z? derive from epoch; use
    # a received timestamp after the source timestamp to avoid future flags.
    source_dt = datetime.fromtimestamp(1797678600000 / 1000, tz=timezone.utc)
    received = source_dt + timedelta(milliseconds=200)
    clock.values = [received + timedelta(seconds=i, milliseconds=10)
                    for i in range(20)]

    out = ingestor.ingest("binance", msg, received, raw_channel="trade")
    assert out.status == "accepted" and len(out.events) == 1
    assert out.events[0].data_quality_status == "ok"
    # Duplicate redelivery: raw preserved again, canonical event not duplicated.
    dup = ingestor.ingest("binance", msg, received + timedelta(seconds=1),
                          raw_channel="trade")
    assert dup.status == "duplicate" and dup.events == ()

    # Book ticker has no venue timestamp; source_timestamp stays None.
    ticker = {"stream": "btcusdt@bookTicker",
              "data": {"u": 400900217, "s": "BTCUSDT", "b": "100.0",
                       "B": "1", "a": "100.5", "A": "2"}}
    missing = ingestor.ingest("binance", ticker,
                              received + timedelta(seconds=2),
                              raw_channel="book_ticker")
    assert missing.events[0].source_timestamp is None
    assert FLAG_SOURCE_TS_MISSING in missing.events[0].quality_flags
    assert missing.events[0].data_quality_status == "degraded"

    # Out-of-order exchange timestamp is preserved and flagged.
    later = _binance_trade(trade_id=2, ts_ms=1797678601000)
    earlier = _binance_trade(trade_id=3, ts_ms=1797678600500)
    ingestor.ingest("binance", later, received + timedelta(seconds=3),
                    raw_channel="trade")
    ooo = ingestor.ingest("binance", earlier, received + timedelta(seconds=4),
                          raw_channel="trade")
    assert FLAG_OUT_OF_ORDER in ooo.events[0].quality_flags
    assert ooo.events[0].data_quality_status == "degraded"
    assert ooo.events[0].source_timestamp is not None

    # Invalid payload still lands in raw archive, never canonical.
    bad = _binance_trade(trade_id=4, price="not-a-number",
                         ts_ms=1797678602000)
    rejected = ingestor.ingest("binance", bad,
                               received + timedelta(seconds=5),
                               raw_channel="trade")
    assert rejected.status == "rejected" and rejected.events == ()

    # Malformed text is preserved raw and rejected.
    bad_json = ingestor.ingest("binance", "{not-json",
                               received + timedelta(seconds=6),
                               raw_channel="unknown", raw_text="{not-json")
    assert bad_json.status == "rejected"

    parquet.flush()
    rows = parquet.read_rows(date=received.date().isoformat())
    assert len(rows) == 4
    assert sum(1 for r in rows if FLAG_SOURCE_TS_MISSING in r["quality_flags"]) == 1
    assert sum(1 for r in rows if FLAG_OUT_OF_ORDER in r["quality_flags"]) == 1
    rejections = db.query("SELECT reason FROM ingest_rejections ORDER BY id")
    reasons = [r[0] for r in rejections]
    assert any("duplicate" in reason for reason in reasons)
    assert any("validation" in reason for reason in reasons)
    assert any("json" in reason for reason in reasons)

    # Raw archives preserve every delivery including duplicates and invalid.
    raw_files = sorted((paths.raw / f"date={received.date().isoformat()}"
                        / "source=binance").glob("*.jsonl.gz"))
    raw_count = 0
    for p in raw_files:
        with gzip.open(p, "rt", encoding="utf-8") as fh:
            raw_count += sum(1 for _ in fh)
    assert raw_count == 7

    # Sealed holdout receipt is refused before any raw bytes are written.
    with pytest.raises(PermissionError):
        ingestor.ingest("binance", msg, parse_utc("2026-11-02T10:00:00Z"),
                        raw_channel="trade")
    assert not (paths.raw / "date=2026-11-02").exists()
    archive.close()
    db.close()
