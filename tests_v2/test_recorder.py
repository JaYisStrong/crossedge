from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from pathlib import Path

import pytest

from crossedge_v2.config import load_config, storage_paths
from crossedge_v2.discovery import parse_gamma_event
from crossedge_v2.recorder import Recorder
from crossedge_v2.storage import SQLiteStore
from crossedge_v2.timeutil import parse_utc

T0 = parse_utc("2026-12-19T12:00:00.000Z")
CLOSE = parse_utc("2026-12-19T13:00:00.000Z")


def _holdout(tmp_path):
    path = tmp_path / "holdout.json"
    path.write_text(json.dumps({
        "dataset": "test/dataset", "holdout_start": "2026-11-01",
        "holdout_end": "2026-11-03",
        "dates": ["2026-11-01", "2026-11-02", "2026-11-03"],
    }), encoding="utf-8")
    return path


def _write_config(tmp_path) -> Path:
    _holdout(tmp_path)
    payload = {
        "schema_version": 1,
        "config_version": "v2-recorder-test",
        "holdout_path": "holdout.json",
        "storage": {
            "data_root": "v2data",
            "parquet_flush_seconds": 0.05,
            "parquet_batch_size": 100,
        },
        "clock": {
            "ntp_servers": ["time.example.invalid"],
            "ntp_port": 123,
            "timeout_seconds": 0.05,
            "interval_seconds": 0.05,
            "offset_warning_ms": 250.0,
        },
        "feed": {
            "stall_seconds": 1.0,
            "reconnect_base_seconds": 0.01,
            "reconnect_max_seconds": 0.05,
            "heartbeat_seconds": 0.05,
            "discovery_interval_seconds": 0.07,
            "coverage_interval_seconds": 999.0,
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
    path = tmp_path / "config" / "v2" / "recorder.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _candidate(condition_suffix: str, up_token: str, down_token: str,
               close=CLOSE):
    start = close - timedelta(seconds=300)
    start_epoch = int(start.timestamp())
    slug = f"btc-updown-5m-{start_epoch}"
    end_text = close.strftime("%Y-%m-%dT%H:%M:%SZ")
    event = {
        "slug": slug,
        "endDate": end_text,
        "markets": [{
            "slug": slug,
            "conditionId": f"0x01a2fab{condition_suffix}",
            "question": "Bitcoin Up or Down - test",
            "outcomes": '["Up", "Down"]',
            "clobTokenIds": json.dumps([up_token, down_token]),
            "endDate": end_text,
            "active": True,
            "closed": False,
            "acceptingOrders": True,
            "feesEnabled": True,
            "feeSchedule": {
                "exponent": 1, "rate": 0.05,
                "takerOnly": True, "rebateRate": 0.2,
            },
            "orderPriceMinTickSize": 0.01,
            "orderMinSize": 5,
            "description": (
                "Resolves using Chainlink 60-second TWAP at the end greater "
                "than or equal to the 60-second TWAP at the beginning."
            ),
            "resolutionSource": "https://data.chain.link/streams/btc-usd-twap-60s-streams",
        }],
    }
    return parse_gamma_event(event, T0)[0]


class FakeFeed:
    instances = []

    def __init__(self, **kwargs):
        self.name = kwargs["name"]
        self.url = kwargs["url"]
        self.on_message = kwargs["on_message"]
        self.on_gap = kwargs["on_gap"]
        self.subscribe = kwargs["subscribe"]
        self.clock = kwargs["clock"]
        self.stats = {"frames_received": 0, "disconnects": 0, "stalls": 0}
        FakeFeed.instances.append(self)

    async def run(self, stop_event):
        received = parse_utc(self.clock())
        source_ms = int((received - timedelta(seconds=1)).timestamp() * 1000)
        if self.name == "binance":
            frame = {
                "stream": "btcusdt@aggTrade",
                "data": {
                    "e": "aggTrade", "E": source_ms, "T": source_ms,
                    "s": "BTCUSDT", "a": 1001, "p": "100.0", "q": "1.0",
                    "m": False,
                },
            }
        elif self.name == "coinbase":
            frame = {
                "type": "ticker", "sequence": 2001, "product_id": "BTC-USD",
                "price": "100.0", "best_bid": "99.0", "best_ask": "101.0",
                "time": "2026-12-19T11:59:59.000Z",
            }
        elif self.name == "polymarket":
            assets = self.subscribe[0]["assets_ids"]
            frame = [{
                "asset_id": assets[0],
                "market": assets[0],
                "bids": [{"price": "0.48", "size": "100"}],
                "asks": [{"price": "0.52", "size": "100"}],
                "timestamp": str(source_ms),
                "hash": f"snap-{assets[0]}",
                "event_type": "book",
            }]
        else:  # pragma: no cover
            raise AssertionError(self.name)
        await self.on_message(json.dumps(frame), received, ())
        self.stats["frames_received"] += 1
        await stop_event.wait()


def test_recorder_runs_public_feeds_discovers_switches_clob_and_writes_coverage(tmp_path):
    FakeFeed.instances = []
    cfg = load_config(_write_config(tmp_path), base_dir=tmp_path)
    paths = storage_paths(cfg.data_root)
    cand_a = _candidate("a" * 40, "up-token-a", "down-token-a")
    cand_b = _candidate("b" * 40, "up-token-b", "down-token-b",
                        close=CLOSE + timedelta(minutes=5))
    discover_calls = []
    ntp_calls = []

    def fake_discover(config, now):
        assert config is cfg
        discover_calls.append(now)
        # First discovery subscribes window A; a later periodic discovery
        # refreshes the public CLOB subscription to window B.
        return [cand_a] if len(discover_calls) == 1 else [cand_b]

    def fake_ntp(server, port=123, timeout=2.0):
        ntp_calls.append((server, port, timeout))
        return 1.0, 2.0

    recorder = Recorder(
        cfg, clock=lambda: T0, discover=fake_discover,
        feed_factory=FakeFeed, ntp_query=fake_ntp)
    summary = recorder.run(max_seconds=0.25)

    assert summary["status"] == "stopped"
    assert summary["paper_only"] is True
    assert summary["sources"] == ["binance", "coinbase", "polymarket"]
    assert summary["chainlink"]["mode"] == "historical_replay_only_live_unavailable"
    assert summary["chainlink"]["live_enabled"] is False
    assert summary["chainlink"]["status"] == "live_unavailable_public_only"
    assert summary["gaps_total"] == 0
    assert summary["discovery_calls"] >= 2
    assert discover_calls and all(now == T0 for now in discover_calls)
    assert ntp_calls and ntp_calls[0] == ("time.example.invalid", 123, 0.05)

    # Binance + Coinbase started once; Polymarket started for A and restarted
    # for B when discovery changed the active asset set.
    instances_by_name = {}
    for inst in FakeFeed.instances:
        instances_by_name.setdefault(inst.name, []).append(inst)
    assert len(instances_by_name["binance"]) == 1
    assert len(instances_by_name["coinbase"]) == 1
    assert len(instances_by_name["polymarket"]) == 2
    assert instances_by_name["polymarket"][0].subscribe[0]["assets_ids"] == [
        "down-token-a", "up-token-a"]
    assert instances_by_name["polymarket"][1].subscribe[0]["assets_ids"] == [
        "down-token-b", "up-token-b"]
    assert instances_by_name["coinbase"][0].subscribe == [{
        "type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["ticker"]}]
    assert summary["frames"]["binance"]["frames_received"] == 1
    assert summary["frames"]["coinbase"]["frames_received"] == 1
    assert summary["frames"]["polymarket"]["frames_received"] == 2
    assert summary["ingest_stats"]["accepted_events"] == 4
    assert summary["ingest_stats"]["rejections"] == 0
    assert summary["polymarket_assets"] == [
        "down-token-b", "up-token-b"]

    db = SQLiteStore(paths.sqlite, cfg.holdout, initialize=True)
    try:
        run = db.query("SELECT * FROM recorder_runs")[0]
        assert run["run_id"] == summary["run_id"]
        assert run["status"] == "stopped"
        assert run["config_version"] == "v2-recorder-test"
        assert run["gaps_count"] == 0
        assert json.loads(run["frames_counts_json"]) == summary["frames"]
        heartbeats = db.query(
            "SELECT * FROM recorder_heartbeats WHERE run_id=? ORDER BY id",
            (summary["run_id"],))
        assert len(heartbeats) >= 2
        clock_rows = db.query("SELECT * FROM clock_offsets ORDER BY id")
        assert len(clock_rows) >= 1
        assert clock_rows[0]["reachable"] == 1
        assert clock_rows[0]["offset_ms"] == 1.0
        markets = db.query("SELECT * FROM markets ORDER BY condition_id")
        # A was recorded on first discovery and B on later ones.
        assert [m["condition_id"] for m in markets] == [
            cand_a.condition_id, cand_b.condition_id]
        assert all(m["metadata_status"].startswith("phase1_") for m in markets)
        assert markets[0]["tick_size"] == 0.01
        assert markets[0]["min_order_size"] == 5.0
        assert markets[0]["fee_taker_rate"] == 0.05
        rejections = db.query("SELECT * FROM ingest_rejections")
        gaps = db.query("SELECT * FROM feed_gaps")
        assert rejections == [] and gaps == []
    finally:
        db.close()

    report_path = paths.reports / "coverage_2026-12-19.json"
    assert report_path.exists()
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["status"] == "ok"
    assert report["event_counts"]["total"] == 4
    assert report["event_counts"]["by_source"] == {
        "binance": 1, "coinbase": 1, "polymarket": 2}
    assert report["event_counts"]["by_channel"] == {
        "book_snapshot": 2, "ticker": 1, "trade": 1}
    assert report["clock_offsets"]["checks"] >= 1
    assert report["clock_offsets"]["max_abs_offset_ms"] == 1.0
    assert report["raw_archive"]["file_count"] == 3
    # Raw archive contains the four feed frames plus one archived Gamma event
    # for each of the (at least two) discovery calls.
    assert report["raw_archive"]["lines"] >= 4 + summary["discovery_calls"]
    assert (paths.reports / "coverage_2026-12-19.md").exists()
    assert any(item["date"] == "2026-12-19"
               for item in summary["coverage"]["written"])
    summary_path = paths.data_root / summary["summary_path"]
    assert summary_path.exists()
    assert json.loads(summary_path.read_text(encoding="utf-8")) == summary

    # Raw CLOB file keeps the exact text frame sent by the fake feed (no
    # reserialization by FeedClient/Recorder before raw storage).
    import gzip
    raw_clob = (paths.raw / "date=2026-12-19" / "source=polymarket" /
                "polymarket_2026-12-19T12.jsonl.gz")
    records = [json.loads(line) for line in gzip.open(raw_clob, "rt")]
    feed_records = [r for r in records if r["channel"] == "polymarket_book_snapshot"]
    assert len(feed_records) == 2
    assert json.loads(feed_records[0]["raw"])[0]["asset_id"] == "down-token-a"
    assert json.loads(feed_records[1]["raw"])[0]["asset_id"] == "down-token-b"


def test_recorder_records_discovery_failure_as_gap_and_keeps_running(tmp_path):
    FakeFeed.instances = []
    cfg = load_config(_write_config(tmp_path), base_dir=tmp_path)
    paths = storage_paths(cfg.data_root)

    def failing_discover(config, now):
        raise ConnectionError("gamma unreachable")

    recorder = Recorder(
        cfg, clock=lambda: T0, discover=failing_discover,
        feed_factory=FakeFeed, ntp_query=lambda server, **kw: (1.0, 2.0))
    summary = recorder.run(max_seconds=0.12)
    assert summary["status"] == "stopped"
    assert summary["gaps_total"] >= 1
    assert summary["gaps_by_source"].get("polymarket", 0) >= 1
    assert summary["polymarket_assets"] == []
    assert not any(inst.name == "polymarket" for inst in FakeFeed.instances)
    assert summary["frames"]["binance"]["frames_received"] == 1
    assert summary["frames"]["coinbase"]["frames_received"] == 1
    db = SQLiteStore(paths.sqlite, cfg.holdout, initialize=True)
    try:
        gaps = db.query("SELECT * FROM feed_gaps")
        assert gaps and all(g["source"] == "polymarket" for g in gaps)
        assert any(g["kind"] == "discovery_error" for g in gaps)
        assert "gamma unreachable" in gaps[0]["detail"]
    finally:
        db.close()
    # Shutdown coverage still exists and surfaces the gap.
    report = json.loads(
        (paths.reports / "coverage_2026-12-19.json").read_text(encoding="utf-8"))
    assert report["feed_gaps"]["total"] >= 1
    assert report["event_counts"]["total"] == 2  # binance + coinbase only


def test_recorder_rejects_invalid_duration(tmp_path):
    cfg = load_config(_write_config(tmp_path), base_dir=tmp_path)
    recorder = Recorder(cfg, clock=lambda: T0)
    with pytest.raises(ValueError):
        recorder.run(max_seconds=0)
    with pytest.raises(ValueError):
        recorder.run(max_seconds=float("nan"))
