from __future__ import annotations

import json
from pathlib import Path

import pytest

from crossedge_v2.config import ConfigError, load_config, storage_paths
from crossedge_v2.holdout import HoldoutConfigError, HoldoutGuard


def _holdout_payload(start="2026-11-01", end="2026-11-03",
                     dates=None, dataset="test/dataset"):
    return {
        "dataset": dataset,
        "holdout_start": start,
        "holdout_end": end,
        "dates": dates if dates is not None else [
            "2026-11-01", "2026-11-02", "2026-11-03"],
        "note": "sealed",
    }


def _config_payload(tmp_path: Path, holdout_path: str = "holdout.json"):
    return {
        "schema_version": 1,
        "config_version": "v2-test",
        "holdout_path": holdout_path,
        "storage": {
            "data_root": "v2data",
            "parquet_flush_seconds": 5.0,
            "parquet_batch_size": 1000,
        },
        "clock": {
            "ntp_servers": ["time.example.invalid"],
            "ntp_port": 123,
            "timeout_seconds": 2.0,
            "interval_seconds": 300.0,
            "offset_warning_ms": 250.0,
        },
        "feed": {
            "stall_seconds": 15.0,
            "reconnect_base_seconds": 1.0,
            "reconnect_max_seconds": 30.0,
            "heartbeat_seconds": 10.0,
            "discovery_interval_seconds": 30.0,
            "coverage_interval_seconds": 86400.0,
        },
        "endpoints": {
            "binance_ws": "wss://example.invalid/binance",
            "coinbase_ws": "wss://example.invalid/coinbase",
            "polymarket_clob_ws": "wss://example.invalid/clob",
            "gamma_events_url": "https://example.invalid/gamma/events",
            "chainlink_mode": "historical_replay_only_live_unavailable",
            "chainlink_live_enabled": False,
        },
    }


def _write_config(tmp_path: Path, payload: dict | None = None) -> Path:
    root = tmp_path / "config" / "v2"
    root.mkdir(parents=True, exist_ok=True)
    path = root / "recorder.json"
    path.write_text(json.dumps(payload if payload is not None
                               else _config_payload(tmp_path)), encoding="utf-8")
    return path


def test_load_config_resolves_paths_and_defaults(tmp_path):
    payload = _config_payload(tmp_path)
    payload["clock"].pop("ntp_port")
    payload["feed"].pop("coverage_interval_seconds")
    path = _write_config(tmp_path, payload)
    (tmp_path / "holdout.json").write_text(json.dumps(_holdout_payload()),
                                           encoding="utf-8")

    cfg = load_config(path, base_dir=tmp_path)

    assert cfg.schema_version == 1
    assert cfg.config_version == "v2-test"
    assert cfg.data_root == (tmp_path / "v2data").resolve()
    assert cfg.holdout_path == (tmp_path / "holdout.json").resolve()
    assert cfg.clock.ntp_port == 123
    assert cfg.feed.coverage_interval_seconds == 86400.0
    paths = storage_paths(cfg.data_root)
    assert paths.raw == (tmp_path / "v2data" / "raw")
    assert paths.parquet == (tmp_path / "v2data" / "parquet")
    assert paths.sqlite == (tmp_path / "v2data" / "crossedge_v2.sqlite")
    assert paths.reports == (tmp_path / "v2data" / "reports")


@pytest.mark.parametrize("mutation", [
    lambda p: p.pop("clock"),
    lambda p: p["storage"].update(parquet_flush_seconds=0),
    lambda p: p["clock"].update(offset_warning_ms=-1),
    lambda p: p["clock"].update(ntp_servers=[]),
    lambda p: p["clock"].update(timeout_seconds=0),
    lambda p: p["feed"].update(stall_seconds=0),
    lambda p: p["feed"].update(reconnect_base_seconds=10,
                               reconnect_max_seconds=1),
    lambda p: p["endpoints"].update(binance_ws="http://example.invalid/feed"),
    lambda p: p["endpoints"].update(chainlink_live_enabled=True),
    lambda p: p["endpoints"].update(chainlink_mode="live"),
    lambda p: p.update(schema_version=2),
    lambda p: p.update(unexpected_key=1),
])
def test_config_rejects_invalid_or_unsafe_values(tmp_path, mutation):
    payload = _config_payload(tmp_path)
    mutation(payload)
    path = _write_config(tmp_path, payload)
    (tmp_path / "holdout.json").write_text(json.dumps(_holdout_payload()),
                                           encoding="utf-8")

    with pytest.raises(ConfigError):
        load_config(path, base_dir=tmp_path)


def test_config_requires_holdout_file_fail_closed(tmp_path):
    payload = _config_payload(tmp_path)
    payload["storage"]["data_root"] = str((tmp_path / "v2data").resolve())
    payload["holdout_path"] = str((tmp_path / "missing_holdout.json").resolve())
    path = _write_config(tmp_path, payload)

    with pytest.raises(ConfigError) as excinfo:
        load_config(path, base_dir=tmp_path)
    assert "holdout" in str(excinfo.value).lower()


def test_holdout_guard_seals_declared_range_and_boundaries(tmp_path):
    path = tmp_path / "holdout.json"
    path.write_text(json.dumps(_holdout_payload()), encoding="utf-8")

    guard = HoldoutGuard.load(path)

    assert guard.is_sealed("2026-11-01")
    assert guard.is_sealed("2026-11-02")
    assert guard.is_sealed("2026-11-03")
    assert not guard.is_sealed("2026-10-31")
    assert not guard.is_sealed("2026-11-04")
    assert not guard.is_sealed("2026-09-15")
    guard.require_allowed("2026-09-15", "2026-11-28")
    with pytest.raises(PermissionError):
        guard.require_allowed("2026-11-02")


@pytest.mark.parametrize("payload, match", [
    (None, "missing"),
    ("{not-json", "malformed"),
    (json.dumps({"holdout_start": "2026-11-01"}), "missing"),
    (json.dumps(_holdout_payload(dates=["2026-11-01", "2026-11-02"])),
     "does not cover"),
    (json.dumps(_holdout_payload(start="2026-11-05", end="2026-11-01",
                                 dates=[])), "order"),
    (json.dumps(_holdout_payload(dates=["not-a-date"])), "invalid"),
])
def test_holdout_guard_fails_closed_on_missing_or_malformed_config(
        tmp_path, payload, match):
    path = tmp_path / "holdout.json"
    if payload is not None:
        path.write_text(payload, encoding="utf-8")

    with pytest.raises(HoldoutConfigError) as excinfo:
        HoldoutGuard.load(path)
    assert match in str(excinfo.value).lower()


def test_holdout_guard_requires_valid_date(tmp_path):
    path = tmp_path / "holdout.json"
    path.write_text(json.dumps(_holdout_payload()), encoding="utf-8")
    guard = HoldoutGuard.load(path)

    with pytest.raises((ValueError, HoldoutConfigError)):
        guard.is_sealed("not-a-date")
    with pytest.raises((ValueError, HoldoutConfigError)):
        guard.require_allowed("2026-11-02T10:00:00")
