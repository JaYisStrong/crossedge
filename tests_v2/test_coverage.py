from __future__ import annotations

import hashlib
import json
from datetime import timedelta

import pytest

from crossedge_v2.coverage import (
    build_daily_coverage,
    main as coverage_main,
    write_daily_coverage_report,
)
from crossedge_v2.holdout import HoldoutGuard
from crossedge_v2.schema import FLAG_OUT_OF_ORDER, CanonicalEvent
from crossedge_v2.storage import (
    ParquetEventStore,
    RawArchive,
    SQLiteStore,
    storage_paths,
)
from crossedge_v2.timeutil import format_utc, parse_utc

T0 = parse_utc("2026-12-19T10:00:00.000Z")
REPORT_NOW = parse_utc("2026-12-20T00:05:00.000Z")


def _guard(tmp_path) -> HoldoutGuard:
    path = tmp_path / "holdout.json"
    path.write_text(json.dumps({
        "dataset": "test", "holdout_start": "2026-11-01",
        "holdout_end": "2026-11-03",
        "dates": ["2026-11-01", "2026-11-02", "2026-11-03"],
    }), encoding="utf-8")
    return HoldoutGuard.load(path)


def _event(event_id, source, channel, ts, *, status="ok", flags=()):
    return CanonicalEvent(
        event_id=event_id, source=source, channel=channel, market_id=None,
        source_timestamp=ts, received_timestamp=ts + timedelta(milliseconds=2),
        ingestion_timestamp=ts + timedelta(milliseconds=3), payload={"id": event_id},
        data_quality_status=status, quality_flags=tuple(flags))


def _seed_stores(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    raw = RawArchive(paths.raw, guard)
    parquet = ParquetEventStore(paths.parquet, guard, batch_size=100)
    db = SQLiteStore(paths.sqlite, guard, initialize=True)
    return guard, paths, raw, parquet, db


def test_daily_coverage_report_counts_events_raw_gaps_rejections_clock(tmp_path):
    guard, paths, raw, parquet, db = _seed_stores(tmp_path)
    parquet.add(_event("e1", "binance", "trade", T0))
    parquet.add(_event("e2", "binance", "trade", T0 + timedelta(seconds=1),
                       status="degraded", flags=(FLAG_OUT_OF_ORDER,)))
    parquet.add(_event("e3", "coinbase", "ticker", T0 + timedelta(seconds=2)))
    parquet.flush()

    raw.write("binance", "trade", {"p": "1"}, T0, T0 + timedelta(milliseconds=3))
    raw.write("coinbase", "ticker", {"price": "2"},
              T0 + timedelta(seconds=2), T0 + timedelta(seconds=2, milliseconds=3))

    db.record_gap("binance", "disconnect", "backoff", T0 + timedelta(seconds=5))
    db.record_gap("binance", "disconnect", "backoff", T0 + timedelta(seconds=6))
    db.record_rejection("binance", "trade", T0 + timedelta(seconds=7),
                        "duplicate", raw_path="/tmp/x", raw_sha256="abc")
    db.record_clock_offset(checked_at=T0, server="ntp-a", offset_ms=300.0,
                           round_trip_ms=10.0, threshold_ms=250.0,
                           exceeds_threshold=True, reachable=True)
    db.record_clock_offset(checked_at=T0 + timedelta(minutes=5), server=None,
                           offset_ms=None, round_trip_ms=None,
                           threshold_ms=250.0, exceeds_threshold=False,
                           reachable=False, error="timeout")

    report = build_daily_coverage(
        paths, guard, "2026-12-19", sqlite_store=db,
        parquet_store=parquet, now=lambda: REPORT_NOW)
    assert report["schema_version"] == 1
    assert report["date"] == "2026-12-19"
    assert report["generated_at"] == "2026-12-20T00:05:00.000Z"
    assert report["event_counts"]["total"] == 3
    assert report["event_counts"]["by_source"] == {"binance": 2, "coinbase": 1}
    assert report["event_counts"]["by_channel"] == {"trade": 2, "ticker": 1}
    assert report["event_counts"]["by_quality_status"] == {
        "ok": 2, "degraded": 1}
    assert report["event_counts"]["flagged"] == 1
    assert report["quality_flag_counts"] == {FLAG_OUT_OF_ORDER: 1}
    assert report["feed_gaps"]["total"] == 2
    assert report["feed_gaps"]["by_kind"] == {"disconnect": 2}
    assert report["feed_gaps"]["by_source"] == {"binance": 2}
    assert report["ingest_rejections"]["total"] == 1
    assert report["ingest_rejections"]["by_reason"] == {"duplicate": 1}
    assert report["clock_offsets"]["checks"] == 2
    assert report["clock_offsets"]["reachable"] == 1
    assert report["clock_offsets"]["unreachable"] == 1
    assert report["clock_offsets"]["exceeds_threshold"] == 1
    assert report["clock_offsets"]["max_abs_offset_ms"] == 300.0
    assert report["raw_archive"]["file_count"] == 2
    assert report["raw_archive"]["lines"] == 2
    assert report["raw_archive"]["bytes"] > 0
    assert report["raw_archive"]["by_source"]["binance"]["files"] == 1
    assert report["raw_archive"]["by_source"]["coinbase"]["files"] == 1
    assert report["raw_archive"]["errors"] == []
    assert report["status"] == "degraded"

    written = write_daily_coverage_report(
        paths, guard, "2026-12-19", sqlite_store=db,
        parquet_store=parquet, now=lambda: REPORT_NOW)
    assert written == report
    json_path = paths.reports / "coverage_2026-12-19.json"
    md_path = paths.reports / "coverage_2026-12-19.md"
    assert json_path.exists() and md_path.exists()
    assert json.loads(json_path.read_text(encoding="utf-8")) == report
    md = md_path.read_text(encoding="utf-8")
    assert "2026-12-19" in md and "binance" in md and "clock" in md.lower()
    raw.close()
    parquet.flush()
    db.close()


def test_daily_coverage_empty_date_is_zeroed_not_an_error(tmp_path):
    guard, paths, raw, parquet, db = _seed_stores(tmp_path)
    report = write_daily_coverage_report(
        paths, guard, "2026-12-18", sqlite_store=db,
        parquet_store=parquet, now=lambda: REPORT_NOW)
    assert report["status"] == "no_data"
    assert report["event_counts"]["total"] == 0
    assert report["feed_gaps"]["total"] == 0
    assert report["ingest_rejections"]["total"] == 0
    assert report["clock_offsets"]["checks"] == 0
    assert report["raw_archive"]["file_count"] == 0
    assert report["raw_archive"]["lines"] == 0
    assert (paths.reports / "coverage_2026-12-18.json").exists()
    raw.close()
    parquet.flush()
    db.close()


def test_daily_coverage_refuses_sealed_holdout_before_creating_report(tmp_path):
    guard, paths, raw, parquet, db = _seed_stores(tmp_path)
    reports_dir = paths.reports
    assert not reports_dir.exists()
    with pytest.raises(PermissionError):
        build_daily_coverage(
            paths, guard, "2026-11-02", sqlite_store=db,
            parquet_store=parquet, now=lambda: REPORT_NOW)
    with pytest.raises(PermissionError):
        write_daily_coverage_report(
            paths, guard, "2026-11-02", sqlite_store=db,
            parquet_store=parquet, now=lambda: REPORT_NOW)
    assert not reports_dir.exists()
    raw.close()
    parquet.flush()
    db.close()


def test_coverage_cli_writes_report_for_configured_data_root(tmp_path, capsys):
    guard_path = tmp_path / "holdout.json"
    guard_path.write_text(json.dumps({
        "dataset": "test", "holdout_start": "2026-11-01",
        "holdout_end": "2026-11-03",
        "dates": ["2026-11-01", "2026-11-02", "2026-11-03"],
    }), encoding="utf-8")
    config_path = tmp_path / "recorder.json"
    config_path.write_text(json.dumps({
        "schema_version": 1,
        "config_version": "test",
        "holdout_path": str(guard_path),
        "storage": {
            "data_root": str(tmp_path / "v2"),
            "parquet_flush_seconds": 1.0,
            "parquet_batch_size": 100,
        },
        "clock": {
            "ntp_servers": ["time.example.invalid"],
            "timeout_seconds": 1.0,
            "interval_seconds": 60.0,
            "offset_warning_ms": 250.0,
        },
        "feed": {
            "stall_seconds": 30.0,
            "reconnect_base_seconds": 1.0,
            "reconnect_max_seconds": 30.0,
            "heartbeat_seconds": 15.0,
            "discovery_interval_seconds": 30.0,
        },
        "endpoints": {
            "binance_ws": "wss://stream.example.invalid/ws",
            "coinbase_ws": "wss://ws.example.invalid",
            "polymarket_clob_ws": "wss://clob.example.invalid/ws/market",
            "gamma_events_url": "https://gamma.example.invalid/events",
            "chainlink_mode": "historical_replay_only_live_unavailable",
            "chainlink_live_enabled": False,
        },
    }), encoding="utf-8")

    assert coverage_main(["--config", str(config_path),
                          "--date", "2026-12-19"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["date"] == "2026-12-19"
    assert payload["status"] == "no_data"
    report_json = tmp_path / "v2" / "reports" / "coverage_2026-12-19.json"
    assert report_json.exists()
    assert json.loads(report_json.read_text(encoding="utf-8")) == payload
    assert (tmp_path / "v2" / "reports" /
            "coverage_2026-12-19.md").exists()


def test_daily_coverage_surfaces_corrupt_raw_archive_file(tmp_path):
    guard, paths, raw, parquet, db = _seed_stores(tmp_path)
    corrupt = (paths.raw / "date=2026-12-19" / "source=binance" /
               "binance_2026-12-19T10.jsonl.gz")
    corrupt.parent.mkdir(parents=True, exist_ok=True)
    corrupt.write_bytes(b"not-a-gzip-file")
    report = build_daily_coverage(
        paths, guard, "2026-12-19", sqlite_store=db,
        parquet_store=parquet, now=lambda: REPORT_NOW)
    assert report["raw_archive"]["file_count"] == 1
    assert report["raw_archive"]["corrupt_file_count"] == 1
    assert len(report["raw_archive"]["errors"]) == 1
    assert report["status"] == "degraded"
    raw.close()
    parquet.flush()
    db.close()
