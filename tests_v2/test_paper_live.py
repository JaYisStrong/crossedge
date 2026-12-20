from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sqlite3
from datetime import timedelta
from pathlib import Path

import pytest

from crossedge_v2.holdout import HoldoutGuard
from crossedge_v2.paper_live import (
    BookIntegrityError,
    BookSequenceError,
    CrossedBookError,
    LiveBook,
    MarkoutScheduler,
    PaperLiveConfig,
    PaperLiveRunner,
    PaperLiveWindow,
    PriceToBeatTracker,
    RecorderProbe,
    RecorderStatus,
    WindowState,
    load_paper_live_config,
)
from crossedge_v2.paper_live_store import PaperLiveStore, StatusEvent
from crossedge_v2.paper_live_status import render_status
from crossedge_v2.timeutil import parse_utc

NOW = parse_utc("2026-12-19T12:00:00Z")
EPOCH = int(NOW.timestamp()) // 300 * 300
START = parse_utc("2026-12-19T12:00:00Z")
CLOSE = START + timedelta(minutes=5)


def _config_payload(tmp_path: Path, **overrides):
    payload = {
        "schema_version": 1,
        "config_version": "test-paper-live",
        "mode": "paper_live_observation",
        "recorder_pid_file": str(tmp_path / "v2_recorder.pid"),
        "sqlite_path": str(tmp_path / "paper_live.sqlite"),
        "parquet_root": str(tmp_path / "paper_live_parquet"),
        "status_jsonl": str(tmp_path / "paper_live_status.jsonl"),
        "discovery_interval_seconds": 15.0,
        "decision_interval_seconds": 1.0,
        "latency_ms": 500.0,
        "queue_model": "conservative",
        "queue_fraction": 1.0,
        "cancellation_uncertainty_shares": 2.0,
        "maker_margin": 0.01,
        "min_edge": 0.02,
        "max_spread": 0.08,
        "min_top_depth": 5.0,
        "max_feed_age_seconds": 5.0,
        "markout_horizons_seconds": [1, 5, 30],
        "proxy_window_seconds": 60.0,
        "strike_agreement_tolerance": 0.0025,
        "status_refresh_seconds": 1.0,
        "max_runtime_seconds": 60.0,
        "endpoints": {
            "gamma_events_url": "https://gamma-api.polymarket.com/events",
            "polymarket_clob_ws": "wss://ws-subscriptions-clob.polymarket.com/ws/market",
            "binance_ws": "wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/btcusdt@aggTrade",
            "coinbase_ws": "wss://ws-feed.exchange.coinbase.com",
        },
    }
    payload.update(overrides)
    return payload


def _write_config(tmp_path: Path, **overrides) -> Path:
    path = tmp_path / "paper_live.json"
    path.write_text(json.dumps(_config_payload(tmp_path, **overrides)), encoding="utf-8")
    return path


def _guard(tmp_path: Path) -> HoldoutGuard:
    path = tmp_path / "holdout.json"
    path.write_text(json.dumps({
        "dataset": "test", "holdout_start": "2026-11-01",
        "holdout_end": "2026-11-03",
        "dates": ["2026-11-01", "2026-11-02", "2026-11-03"],
    }), encoding="utf-8")
    return HoldoutGuard.load(path)


class _CaptureFeed:
    instances: list["_CaptureFeed"] = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.run_calls = 0
        _CaptureFeed.instances.append(self)

    async def run(self, stop_event):
        self.run_calls += 1
        await stop_event.wait()


def _make_runner(tmp_path: Path, **overrides):
    _CaptureFeed.instances = []
    guard = _guard(tmp_path)
    path = _write_config(tmp_path, **overrides)
    config = load_paper_live_config(path)
    store = PaperLiveStore(
        tmp_path / "paper_live_runtime.sqlite", guard,
        parquet_root=tmp_path / "runtime_parquet",
        status_jsonl=tmp_path / "runtime_status.jsonl",
    )
    runner = PaperLiveRunner(
        config, base_dir=tmp_path, guard=guard, store=store,
        feed_factory=_CaptureFeed, clock=lambda: NOW,
        output=lambda _text: None,
    )
    runner._session_id = "paper-live-test-session"
    return runner, store


async def _cancel_runner_tasks(runner: PaperLiveRunner) -> None:
    if runner._clob_task is not None:
        runner._clob_task.cancel()
        try:
            await runner._clob_task
        except (asyncio.CancelledError, Exception):
            pass
        runner._clob_task = None
    for task in runner._spot_tasks:
        task.cancel()
    if runner._spot_tasks:
        await asyncio.gather(*runner._spot_tasks, return_exceptions=True)
    runner._spot_tasks = []


def _book_frame(asset: str, *, epoch: str = "epoch-1", seq: int = 42,
                bids=None, asks=None):
    return {
        "event_type": "book", "asset_id": asset, "epoch": epoch, "seq": seq,
        "hash": "",
        "bids": bids or [{"price": "0.60", "size": "10"},
                         {"price": "0.59", "size": "5"}],
        "asks": asks or [{"price": "0.62", "size": "8"},
                         {"price": "0.63", "size": "4"}],
    }


def _calibration_artifact(tmp_path: Path) -> tuple[Path, str]:
    payload = {
        "schema_version": 1,
        "calibration_source": "validation_2026-09-18",
        "fitted_dates": [
            "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18",
        ],
        "train_dates": ["2026-09-15", "2026-09-16", "2026-09-17"],
        "validation_dates": ["2026-09-18"],
        "excluded_final_test_dates": ["2026-09-19"],
        "holdout_used": False,
        "probability_bins": 5,
        "confidence": 0.95,
        "min_observations": 100,
        "engine_a": {
            "ladder_step": "A0",
            "bucket_observations": [100, 100, 100, 100, 100],
            "bucket_wins": [99, 99, 99, 99, 99],
            "row_count": 500,
        },
        "engine_b": {
            "variant": {
                "tail_mode": "volatility_multiplier",
                "multiplier": 1.5,
                "df": 6.0,
            },
            "bucket_observations": [100, 100, 100, 100, 100],
            "bucket_wins": [99, 99, 99, 99, 99],
            "row_count": 500,
        },
        "fill_probability": {"intercept": 0.0, "slope": 1.0, "count": 536},
    }
    path = tmp_path / "calibration.json"
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8")
    return path, hashlib.sha256(path.read_bytes()).hexdigest()


def _candidate(**overrides):
    from crossedge_v2.discovery import MarketCandidate

    values = dict(
        slug=f"btc-updown-5m-{EPOCH}", condition_id="cond-1",
        question="Bitcoin Up or Down", slug_epoch=EPOCH,
        window_start=START, close_timestamp=CLOSE,
        expected_close_timestamp=CLOSE, up_token_id="up-token",
        down_token_id="down-token", outcomes=("Up", "Down"),
        outcome_token_ids=("up-token", "down-token"),
        settlement_source="https://data.chain.link/streams/btc-usd-twap-60s-streams",
        rule_text="60-second TWAP at the end is greater than or equal to the 60-second TWAP at the beginning",
        fees_enabled=True, fee_rate=0.05, fee_exponent=1.0,
        fee_taker_only=True, fee_rebate_rate=0.2, tick_size=0.01,
        min_order_size=5.0, active=True, closed=False, accepting_orders=True,
        inference="twap60",
        raw_event={"slug": f"btc-updown-5m-{EPOCH}",
                   "eventMetadata": {"priceToBeat": None},
                   "markets": [{"conditionId": "cond-1"}]},
        raw_market={"conditionId": "cond-1"},
        verification={"token_mapping": True}, exclude_reasons=(),
    )
    values.update(overrides)
    return MarketCandidate(**values)


def test_paper_live_config_is_strict_and_has_no_live_switch(tmp_path):
    config = load_paper_live_config(_write_config(tmp_path))
    assert isinstance(config, PaperLiveConfig)
    assert config.mode == "paper_live_observation"
    for overrides in ({"mode": "live"}, {"live_enabled": True},
                      {"latency_ms": -1.0}, {"queue_model": "magic"}):
        with pytest.raises(ValueError):
            load_paper_live_config(_write_config(tmp_path, **overrides))


def test_live_book_filters_mirrored_price_changes_by_asset_id():
    book = LiveBook(subscribed_assets={"up-token", "down-token"})
    book.apply_snapshot({"asset_id": "up-token", "epoch": "e1", "seq": 1,
                         "bids": [{"price": "0.60", "size": "10"},
                                  {"price": "0.59", "size": "5"}],
                         "asks": [{"price": "0.62", "size": "8"},
                                  {"price": "0.63", "size": "4"}]})
    book.apply_snapshot({"asset_id": "down-token", "epoch": "e1", "seq": 1,
                         "bids": [{"price": "0.38", "size": "7"}],
                         "asks": [{"price": "0.40", "size": "9"}]})
    assert book.best_bid("up-token") == pytest.approx(0.60)
    assert book.best_ask("down-token") == pytest.approx(0.40)
    book.apply_price_change({"price_changes": [
        {"asset_id": "up-token", "side": "BUY", "price": "0.61", "size": "3",
         "epoch": "e1", "seq": 2},
        {"asset_id": "down-token", "side": "BUY", "price": "0.39", "size": "2",
         "epoch": "e1", "seq": 2},
    ]})
    assert book.best_bid("up-token") == pytest.approx(0.61)
    assert book.best_bid("down-token") == pytest.approx(0.39)
    book.apply_price_change({"price_changes": [
        {"asset_id": "unsubscribed", "side": "BUY", "price": "0.50", "size": "99"},
    ]})
    assert book.best_bid("up-token") == pytest.approx(0.61)
    assert "unsubscribed" not in book.assets()
    assert book.ignored_asset_updates == 1


def test_live_book_verifies_best_bid_ask_sort_order_on_every_snapshot():
    book = LiveBook(subscribed_assets={"up-token"})
    # The public CLOB sends bids ascending and asks descending (worst->best);
    # monotonic order is verified and then canonicalized.
    book.apply_snapshot({
        "asset_id": "up-token", "epoch": "e1", "seq": 1,
        "bids": [{"price": "0.50", "size": "1"}, {"price": "0.60", "size": "1"}],
        "asks": [{"price": "0.63", "size": "1"}, {"price": "0.62", "size": "1"}],
    })
    assert book.best_bid("up-token") == pytest.approx(0.60)
    assert book.best_ask("up-token") == pytest.approx(0.62)
    for payload in (
        {"asset_id": "up-token", "epoch": "e1", "seq": 2,
         "bids": [{"price": "0.60", "size": "1"},
                  {"price": "0.50", "size": "1"},
                  {"price": "0.55", "size": "1"}],
         "asks": [{"price": "0.62", "size": "1"}]},
        {"asset_id": "up-token", "epoch": "e1", "seq": 3,
         "bids": [{"price": "0.60", "size": "1"}],
         "asks": [{"price": "0.62", "size": "1"},
                  {"price": "0.63", "size": "1"},
                  {"price": "0.625", "size": "1"}]},
        {"asset_id": "up-token", "epoch": "e1", "seq": 4,
         "bids": [{"price": "0.62", "size": "1"}],
         "asks": [{"price": "0.62", "size": "1"}]},
    ):
        with pytest.raises(BookIntegrityError):
            book.apply_snapshot(payload)
    assert book.integrity_violations == 3


def test_live_book_tracks_epoch_seq_and_forces_resync_on_gap_or_rollover(caplog):
    book = LiveBook(subscribed_assets={"up-token"})
    snapshot = {
        "asset_id": "up-token", "epoch": "e1", "seq": 10, "hash": "",
        "bids": [{"price": "0.59", "size": "5"},
                 {"price": "0.60", "size": "10"}],
        "asks": [{"price": "0.63", "size": "4"},
                 {"price": "0.62", "size": "8"}],
    }
    with caplog.at_level(logging.DEBUG, logger="crossedge_v2.paper_live"):
        book.apply_snapshot(snapshot)
    assert book.epoch_seq("up-token") == ("e1", 10)
    assert book.latest_epoch_seq() == ("e1", 10)
    assert any("hash" in record.getMessage().lower() for record in caplog.records)

    book.apply_price_change({"price_changes": [{
        "asset_id": "up-token", "side": "BUY", "price": "0.61",
        "size": "3", "epoch": "e1", "seq": 11, "hash": "",
    }]})
    assert book.epoch_seq("up-token") == ("e1", 11)
    assert book.best_bid("up-token") == pytest.approx(0.61)

    with pytest.raises(BookSequenceError) as gap:
        book.apply_price_change({"price_changes": [{
            "asset_id": "up-token", "side": "BUY", "price": "0.615",
            "size": "1", "epoch": "e1", "seq": 13,
        }]})
    assert gap.value.reason == "seq_gap"
    assert gap.value.expected_seq == 12 and gap.value.got_seq == 13
    assert book.epoch_seq("up-token") == ("e1", 11)
    assert book.best_bid("up-token") == pytest.approx(0.61)

    with pytest.raises(BookSequenceError) as rollover:
        book.apply_price_change({"price_changes": [{
            "asset_id": "up-token", "side": "BUY", "price": "0.615",
            "size": "1", "epoch": "e2", "seq": 12,
        }]})
    assert rollover.value.reason == "epoch_rollover"
    assert book.epoch_seq("up-token") == ("e1", 11)

    # A fresh snapshot is authoritative and re-anchors the new epoch/seq.
    book.apply_snapshot({**snapshot, "epoch": "e2", "seq": 50})
    book.apply_price_change({"price_changes": [{
        "asset_id": "up-token", "side": "SELL", "price": "0.62",
        "size": "0", "epoch": "e2", "seq": 51,
    }]})
    assert book.epoch_seq("up-token") == ("e2", 51)
    assert book.best_ask("up-token") == pytest.approx(0.63)

    fresh = LiveBook(subscribed_assets={"up-token"})
    with pytest.raises(BookSequenceError) as missing:
        fresh.apply_price_change({"price_changes": [{
            "asset_id": "up-token", "side": "BUY", "price": "0.61",
            "size": "1", "epoch": "e1", "seq": 1,
        }]})
    assert missing.value.reason == "delta_before_snapshot"


def test_live_book_crossed_delta_raises_full_payload_diagnostics():
    book = LiveBook(subscribed_assets={"up-token"})
    book.apply_snapshot({
        "asset_id": "up-token", "epoch": "e1", "seq": 10,
        "bids": [{"price": "0.60", "size": "10"}],
        "asks": [{"price": "0.62", "size": "8"}],
    })
    offending = {
        "asset_id": "up-token", "side": "BUY", "price": "0.63",
        "size": "5", "epoch": "e1", "seq": 11, "hash": "",
    }
    with pytest.raises(CrossedBookError) as crossed:
        book.apply_price_change({"price_changes": [offending]})
    diagnostics = crossed.value.diagnostics
    assert diagnostics["asset_id"] == "up-token"
    assert diagnostics["side"] == "BUY"
    assert diagnostics["price"] == pytest.approx(0.63)
    assert diagnostics["size"] == pytest.approx(5.0)
    assert diagnostics["epoch"] == "e1" and diagnostics["seq"] == 11
    assert diagnostics["before_best_bid"] == pytest.approx(0.60)
    assert diagnostics["before_best_ask"] == pytest.approx(0.62)
    assert diagnostics["after_best_bid"] == pytest.approx(0.63)
    assert diagnostics["after_best_ask"] == pytest.approx(0.62)
    # The rejected delta is rolled back and does not advance seq.
    assert book.best_bid("up-token") == pytest.approx(0.60)
    assert book.epoch_seq("up-token") == ("e1", 10)


def test_price_to_beat_null_does_not_stall_window_and_backfills_later():
    window = PaperLiveWindow(_candidate(), markout_horizons=(1, 5, 30))
    assert window.state is WindowState.READY and window.price_to_beat is None
    window.on_gamma_metadata({"priceToBeat": None, "finalPrice": None}, NOW)
    assert window.state is WindowState.READY
    assert window.price_to_beat_tracker.awaiting is True
    window.on_book_snapshot("up-token", [(0.60, 10.0)], [(0.62, 8.0)], NOW)
    window.on_book_snapshot("down-token", [(0.38, 7.0)], [(0.40, 9.0)], NOW)
    assert window.state is WindowState.ACTIVE
    window.on_gamma_metadata({"priceToBeat": 100.0, "finalPrice": None}, NOW)
    assert window.price_to_beat == pytest.approx(100.0)
    assert window.price_to_beat_tracker.backfilled is True
    window.on_gamma_metadata({"priceToBeat": 100.0, "finalPrice": 101.0}, NOW)
    assert window.state is WindowState.SETTLED and window.outcome == "up"


def test_window_rollover_forces_clean_resync_and_clears_broker_state():
    first = PaperLiveWindow(_candidate(), markout_horizons=(1, 5, 30))
    first.on_book_snapshot("up-token", [(0.60, 10.0)], [(0.62, 8.0)], NOW)
    first.on_book_snapshot("down-token", [(0.38, 7.0)], [(0.40, 9.0)], NOW)
    assert first.state is WindowState.ACTIVE
    first.broker_for("A").submit_maker(
        market_id="cond-1", token_id="up-token", side="BUY", limit_price=0.59,
        quantity=5.0, created_at=NOW, best_bid=0.60, best_ask=0.62,
        displayed_size_at_limit=10.0)
    assert len(first.broker_for("A").active_orders) == 1
    second_candidate = _candidate(
        slug=f"btc-updown-5m-{EPOCH + 300}", condition_id="cond-2",
        slug_epoch=EPOCH + 300, window_start=START + timedelta(minutes=5),
        close_timestamp=CLOSE + timedelta(minutes=5),
        expected_close_timestamp=CLOSE + timedelta(minutes=5),
        up_token_id="up-2", down_token_id="down-2",
        outcome_token_ids=("up-2", "down-2"),
        raw_event={"slug": f"btc-updown-5m-{EPOCH + 300}",
                   "eventMetadata": {"priceToBeat": None}})
    second = first.roll_to(second_candidate, NOW)
    assert first.state is WindowState.SUPERSEDED
    assert first.broker_for("A").active_orders == ()
    assert second.state is WindowState.RESYNCING
    second.on_book_snapshot("up-2", [(0.50, 1.0)], [(0.51, 1.0)], NOW)
    assert second.state is WindowState.RESYNCING
    second.on_book_snapshot("down-2", [(0.49, 1.0)], [(0.50, 1.0)], NOW)
    assert second.state is WindowState.ACTIVE
    assert second.broker_for("A") is not second.broker_for("B")
    assert first.broker_for("A") is not second.broker_for("A")


def test_markout_scheduler_records_horizons_and_waits_for_settlement():
    scheduler = MarkoutScheduler(horizons=(1, 5, 30))
    fill_id = scheduler.schedule(engine="A", token_id="up-token", fill_time=NOW,
                                fill_price=0.50, side="BUY", shares=5.0)
    assert scheduler.pending(fill_id) == (1, 5, 30)
    first = scheduler.observe(NOW + timedelta(seconds=1), {"up-token": 0.60})
    assert first == ((fill_id, 1, pytest.approx(0.10)),)
    assert scheduler.pending(fill_id) == (5, 30)
    scheduler.observe(NOW + timedelta(seconds=5), {"up-token": 0.45})
    scheduler.observe(NOW + timedelta(seconds=30), {"up-token": 0.40})
    record = scheduler.settle(fill_id, payout=1.0, at=NOW + timedelta(minutes=5))
    assert record.markouts[1] == pytest.approx(0.10)
    assert record.markouts[5] == pytest.approx(-0.05)
    assert record.markouts[30] == pytest.approx(-0.10)
    assert record.markouts["settlement"] == pytest.approx(0.50)
    assert record.adverse_selection is True


def test_paper_live_store_sqlite_parquet_jsonl_and_holdout_refusal(tmp_path):
    holdout_path = tmp_path / "holdout.json"
    holdout_path.write_text(json.dumps({
        "dataset": "test", "holdout_start": "2026-11-01",
        "holdout_end": "2026-11-03",
        "dates": ["2026-11-01", "2026-11-02", "2026-11-03"]}), encoding="utf-8")
    guard = HoldoutGuard.load(holdout_path)
    store = PaperLiveStore(tmp_path / "paper_live.sqlite", guard,
                           parquet_root=tmp_path / "parquet",
                           status_jsonl=tmp_path / "status.jsonl")
    store.start_session("s1", NOW, "test-config", recorder_pid=14662)
    store.record_window({"window_id": "w1", "slug": "btc-updown-5m-1",
        "condition_id": "c1", "epoch": 1, "window_start": NOW - timedelta(minutes=5),
        "close_timestamp": NOW, "state": "ACTIVE", "up_token_id": "up",
        "down_token_id": "down", "price_to_beat": None,
        "price_to_beat_source": None, "final_price": None, "outcome": None,
        "updated_at": NOW})
    store.record_prediction({"prediction_id": "p1", "timestamp": NOW,
        "market_id": "c1", "engine": "A", "model_version": "a",
        "feature_snapshot_id": "f1", "probability_json": {"up": 0.6},
        "fair_value_json": {"up": 0.6}, "theoretical_edge": 0.1,
        "execution_adjusted_edge": 0.05, "decision": "NO_TRADE",
        "rejection_reasons_json": ["calibration"], "config_version": "test-config"})
    store.record_status(StatusEvent("s1", NOW, "A", "NO_TRADE",
                                    {"reason": "calibration"}))
    store.flush()
    conn = sqlite3.connect(f"file:{tmp_path / 'paper_live.sqlite'}?mode=ro", uri=True)
    try:
        assert conn.execute("SELECT count(*) FROM live_sessions").fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM predictions").fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM status_events").fetchone()[0] == 1
    finally:
        conn.close()
    assert (tmp_path / "status.jsonl").is_file()
    assert list((tmp_path / "parquet").rglob("*.parquet"))
    with pytest.raises(PermissionError):
        store.record_status(StatusEvent("s1", parse_utc("2026-11-02T00:00:00Z"),
                                        "A", "NO_TRADE", {}))
    store.close()


def test_recorder_probe_is_read_only_and_never_signals(tmp_path):
    pid_file = tmp_path / "v2_recorder.pid"
    pid_file.write_text("14662\n", encoding="utf-8")
    calls = []

    def lister(pid):
        calls.append(pid)
        return "14662\n"

    probe = RecorderProbe(pid_file, process_lister=lister)
    status = probe.check()
    assert status.pid == 14662 and status.alive is True
    assert calls == [14662]
    assert pid_file.read_text() == "14662\n"
    missing = RecorderProbe(tmp_path / "missing.pid", process_lister=lister)
    assert missing.check().pid is None
    assert missing.check().alive is False


def test_status_renderer_is_side_by_side_and_shows_no_trade_and_sources():
    payload = {
        "timestamp": "2026-12-19T12:00:00Z", "market": "btc-updown-5m-1",
        "phase": "settlement_sensitive", "seconds_remaining": 42.0,
        "price_to_beat": 100.0,
        "price_to_beat_source": "gamma_eventMetadata.priceToBeat",
        "data_quality": "ok",
        "unverified_assumptions": ["queue position unobservable"],
        "engines": {
            "A": {"probability": 0.61, "fair_value": 0.62,
                  "execution_adjusted_edge": 0.03, "decision": "NO_TRADE",
                  "reasons": ["calibration_sample_too_small"], "fills": 1,
                  "pnl": -0.10, "markout_1s": -0.02, "markout_5s": 0.01,
                  "markout_30s": None, "markout_settlement": None,
                  "active_orders": 1, "queue_ahead": 12.0},
            "B": {"probability": 0.55, "fair_value": 0.56,
                  "execution_adjusted_edge": 0.01, "decision": "BUY",
                  "reasons": [], "fills": 2, "pnl": 0.20,
                  "markout_1s": 0.01, "markout_5s": -0.01,
                  "markout_30s": 0.00, "markout_settlement": 0.10,
                  "active_orders": 1, "queue_ahead": 7.0},
        },
        "sources": {"polymarket": "0.61/0.63", "binance": "101.2",
                    "coinbase": "101.1", "proxy_twap60": "101.15"},
        "spread": 0.02, "depth": "up 10 / down 8",
    }
    text = render_status(payload, width=160)
    assert "Engine A" in text and "Engine B" in text
    assert "NO_TRADE" in text and "calibration_sample_too_small" in text
    assert "queue position unobservable" in text
    assert "binance" in text.lower() and "coinbase" in text.lower()
    assert "42.0" in text


def test_streamlit_page_is_read_only():
    source = (Path(__file__).resolve().parents[1] / "dashboard" / "pages"
              / "2_Paper_live.py").read_text(encoding="utf-8")
    assert "mode=ro" in source
    assert "query_only" in source
    for forbidden in ("INSERT INTO", "UPDATE ", "DELETE FROM", "DROP TABLE"):
        assert forbidden not in source.upper()


def test_paper_live_store_migrates_existing_window_sessions_schema(tmp_path):
    guard = _guard(tmp_path)
    db_path = tmp_path / "legacy.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        "CREATE TABLE window_sessions ("
        "window_id TEXT PRIMARY KEY, slug TEXT, condition_id TEXT, epoch INTEGER, "
        "window_start TEXT, close_timestamp TEXT, state TEXT, up_token_id TEXT, "
        "down_token_id TEXT, price_to_beat REAL, price_to_beat_source TEXT, "
        "final_price REAL, outcome TEXT, updated_at TEXT);"
    )
    conn.execute(
        "INSERT INTO window_sessions(window_id, state, updated_at) VALUES (?, ?, ?)",
        ("legacy-window", "RESYNCING", "2026-12-19T11:59:00.000Z"),
    )
    conn.commit()
    conn.close()

    store = PaperLiveStore(
        db_path, guard, parquet_root=tmp_path / "parquet",
        status_jsonl=tmp_path / "status.jsonl",
    )
    try:
        store.record_window({
            "window_id": "new-window", "slug": "s", "condition_id": "c",
            "epoch": 1, "window_start": START, "close_timestamp": CLOSE,
            "state": "ACTIVE", "up_token_id": "up", "down_token_id": "down",
            "price_to_beat": None, "price_to_beat_source": None,
            "final_price": None, "outcome": None, "updated_at": NOW,
            "transition_reason": "fresh_two_sided_snapshots",
            "latest_epoch": "epoch-1", "latest_seq": 42,
        })
        columns = {row[1] for row in store._conn.execute(
            "PRAGMA table_info(window_sessions)")}
        assert {"transition_reason", "latest_epoch", "latest_seq"} <= columns
        legacy = store._conn.execute(
            "SELECT state, transition_reason, latest_epoch, latest_seq "
            "FROM window_sessions WHERE window_id=?", ("legacy-window",)
        ).fetchone()
        assert tuple(legacy) == ("RESYNCING", None, None, None)
        row = store._conn.execute(
            "SELECT state, transition_reason, latest_epoch, latest_seq "
            "FROM window_sessions WHERE window_id=?", ("new-window",)
        ).fetchone()
        assert tuple(row) == (
            "ACTIVE", "fresh_two_sided_snapshots", "epoch-1", 42)
    finally:
        store.close()


def test_runner_persists_resyncing_active_settled_transitions(tmp_path):
    runner, store = _make_runner(tmp_path)
    # Use the real public config files if present for deterministic engine config.
    async def scenario():
        runner._stop_event = asyncio.Event()
        await runner._switch_to(_candidate(), NOW)
        conn = sqlite3.connect(str(tmp_path / "paper_live_runtime.sqlite"))
        conn.row_factory = sqlite3.Row
        try:
            row = dict(conn.execute(
                "SELECT * FROM window_sessions WHERE window_id='cond-1'").fetchone())
            assert row["state"] == "RESYNCING"
            assert row["transition_reason"]
            assert row["latest_epoch"] is None and row["latest_seq"] is None

            t1 = NOW + timedelta(seconds=1)
            await runner._on_clob_message(json.dumps(
                _book_frame("up-token", epoch="epoch-1", seq=42)), t1, ())
            await runner._on_clob_message(json.dumps(
                _book_frame("down-token", epoch="epoch-1", seq=42,
                            bids=[{"price": "0.38", "size": "7"}],
                            asks=[{"price": "0.40", "size": "9"}])), t1, ())
            row = dict(conn.execute(
                "SELECT * FROM window_sessions WHERE window_id='cond-1'").fetchone())
            assert row["state"] == "ACTIVE"
            assert row["transition_reason"]
            assert row["latest_epoch"] == "epoch-1"
            assert row["latest_seq"] == 42

            # A valid delta advances the book; settlement persistence must
            # carry the latest epoch/seq at the SETTLED transition.
            await runner._on_clob_message(json.dumps({
                "event_type": "price_change",
                "price_changes": [{
                    "asset_id": "up-token", "side": "BUY",
                    "price": "0.61", "size": "3",
                    "epoch": "epoch-1", "seq": 43,
                }],
            }), t1 + timedelta(seconds=1), ())
            assert runner._active.book.epoch_seq("up-token") == ("epoch-1", 43)

            runner._gamma_override = lambda slug: {
                "slug": slug,
                "eventMetadata": {"priceToBeat": 100.0, "finalPrice": 101.0},
                "markets": [{
                    "outcomes": '["Up", "Down"]',
                    "outcomePrices": '["1", "0"]',
                }],
            }
            await runner._refresh_gamma_metadata(t1 + timedelta(seconds=2))
            row = dict(conn.execute(
                "SELECT * FROM window_sessions WHERE window_id='cond-1'").fetchone())
            assert row["state"] == "SETTLED"
            assert row["transition_reason"]
            assert row["outcome"] == "up"
            assert row["latest_epoch"] == "epoch-1"
            assert row["latest_seq"] == 43
            outcome = conn.execute(
                "SELECT outcome, source FROM outcomes WHERE window_id='cond-1'"
            ).fetchone()
            assert outcome["outcome"] == "up" and outcome["source"] == "gamma"
        finally:
            conn.close()
            await _cancel_runner_tasks(runner)

    try:
        asyncio.run(scenario())
    finally:
        store.close()


def test_runner_gap_to_resync_and_fresh_snapshot_recovery_forwards_keepalive(tmp_path):
    runner, store = _make_runner(
        tmp_path, clob_ping_interval_seconds=11.5,
        clob_ping_timeout_seconds=4.25,
    )

    async def scenario():
        runner._stop_event = asyncio.Event()
        await runner._start_spot_feeds()
        await runner._switch_to(_candidate(), NOW)
        clob = [item for item in _CaptureFeed.instances
                if item.kwargs.get("name") == "polymarket"][-1]
        assert clob.kwargs["ping_interval"] == pytest.approx(11.5)
        assert clob.kwargs["ping_timeout"] == pytest.approx(4.25)
        spot = [item for item in _CaptureFeed.instances
                if item.kwargs.get("name") == "binance"][-1]
        assert "ping_interval" not in spot.kwargs

        t0 = NOW + timedelta(seconds=1)
        for asset in ("up-token", "down-token"):
            await runner._on_clob_message(json.dumps(
                _book_frame(asset, epoch="epoch-1", seq=10)), t0, ())
        assert runner._active.state is WindowState.ACTIVE

        await runner._on_gap("disconnect", "keepalive timeout", t0 + timedelta(seconds=1))
        assert runner._active.state is WindowState.RESYNCING
        conn = sqlite3.connect(str(tmp_path / "paper_live_runtime.sqlite"))
        conn.row_factory = sqlite3.Row
        try:
            row = dict(conn.execute(
                "SELECT * FROM window_sessions WHERE window_id='cond-1'").fetchone())
            assert row["state"] == "RESYNCING"
            assert "disconnect" in row["transition_reason"]
            assert row["latest_epoch"] == "epoch-1"
            assert row["latest_seq"] == 10

            for asset in ("up-token", "down-token"):
                await runner._on_clob_message(json.dumps(
                    _book_frame(asset, epoch="epoch-1", seq=20)), t0 + timedelta(seconds=2), ())
            row = dict(conn.execute(
                "SELECT * FROM window_sessions WHERE window_id='cond-1'").fetchone())
            assert row["state"] == "ACTIVE" and row["latest_seq"] == 20

            # Sequence gap forces RESYNCING rather than applying the delta.
            await runner._on_clob_message(json.dumps({
                "event_type": "price_change",
                "price_changes": [{
                    "asset_id": "up-token", "side": "BUY",
                    "price": "0.61", "size": "3",
                    "epoch": "epoch-1", "seq": 22,
                }],
            }), t0 + timedelta(seconds=3), ())
            assert runner._active.state is WindowState.RESYNCING
            gap = conn.execute(
                "SELECT kind, detail FROM feed_gaps ORDER BY id DESC LIMIT 1"
            ).fetchone()
            assert "seq_gap" in (gap["detail"] or "")
            assert "expected 21" in (gap["detail"] or "")
            assert "got 22" in (gap["detail"] or "")

            for asset in ("up-token", "down-token"):
                await runner._on_clob_message(json.dumps(
                    _book_frame(asset, epoch="epoch-1", seq=30)), t0 + timedelta(seconds=4), ())
            row = dict(conn.execute(
                "SELECT * FROM window_sessions WHERE window_id='cond-1'").fetchone())
            assert row["state"] == "ACTIVE" and row["latest_seq"] == 30
        finally:
            conn.close()
            await _cancel_runner_tasks(runner)

    try:
        asyncio.run(scenario())
    finally:
        store.close()


def test_runner_logs_full_crossed_delta_payload_and_resyncs(tmp_path, caplog):
    runner, store = _make_runner(tmp_path)

    async def scenario():
        runner._stop_event = asyncio.Event()
        await runner._switch_to(_candidate(), NOW)
        t0 = NOW + timedelta(seconds=1)
        await runner._on_clob_message(json.dumps(
            _book_frame("up-token", epoch="epoch-1", seq=42)), t0, ())
        await runner._on_clob_message(json.dumps(
            _book_frame("down-token", epoch="epoch-1", seq=42)), t0, ())
        assert runner._active.state is WindowState.ACTIVE

        crossing = {
            "event_type": "price_change",
            "price_changes": [{
                "asset_id": "up-token", "side": "BUY",
                "price": "0.63", "size": "5",
                "epoch": "epoch-1", "seq": 43, "hash": "",
            }],
        }
        with caplog.at_level(logging.INFO, logger="crossedge_v2.paper_live"):
            await runner._on_clob_message(json.dumps(crossing), t0 + timedelta(seconds=1), ())
        assert runner._active.state is WindowState.RESYNCING
        conn = sqlite3.connect(str(tmp_path / "paper_live_runtime.sqlite"))
        conn.row_factory = sqlite3.Row
        try:
            gap = conn.execute(
                "SELECT kind, detail FROM feed_gaps ORDER BY id DESC LIMIT 1"
            ).fetchone()
            detail = json.loads(gap["detail"])
            assert gap["kind"] == "crossed_delta"
            assert detail["asset_id"] == "up-token"
            assert detail["side"] == "BUY"
            assert float(detail["price"]) == pytest.approx(0.63)
            assert float(detail["size"]) == pytest.approx(5.0)
            assert detail["epoch"] == "epoch-1" and detail["seq"] == 43
            assert float(detail["before_best_bid"]) == pytest.approx(0.60)
            assert float(detail["before_best_ask"]) == pytest.approx(0.62)
            assert float(detail["after_best_bid"]) == pytest.approx(0.63)
            assert float(detail["after_best_ask"]) == pytest.approx(0.62)
            row = dict(conn.execute(
                "SELECT * FROM window_sessions WHERE window_id='cond-1'").fetchone())
            assert row["state"] == "RESYNCING"
            assert "crossed" in row["transition_reason"]
        finally:
            conn.close()
            await _cancel_runner_tasks(runner)
        logged = "\n".join(record.getMessage() for record in caplog.records)
        assert "crossed" in logged.lower()
        assert "0.63" in logged and "epoch-1" in logged

    try:
        asyncio.run(scenario())
    finally:
        store.close()


def test_runner_frozen_validation_gate_and_live_bucket_tracking(tmp_path):
    artifact, digest = _calibration_artifact(tmp_path)
    engine_dir = tmp_path / "config" / "v2"
    engine_dir.mkdir(parents=True)
    # Isolate the calibration gate from the model-disagreement gate.
    (engine_dir / "engine_a.json").write_text(
        json.dumps({"max_disagreement": 1.0}), encoding="utf-8")
    runner, store = _make_runner(
        tmp_path, calibration_mode="frozen_validation",
        calibrator_path=artifact.name, calibrator_sha256=digest,
        calibration_source="validation_2026-09-18",
    )
    decision_now = START + timedelta(seconds=180)
    window = PaperLiveWindow(_candidate(), markout_horizons=(1, 5, 30))
    window.on_gamma_metadata({"priceToBeat": 100.0, "finalPrice": None}, decision_now)
    window.on_book_snapshot(
        "up-token", [(0.55, 10.0), (0.54, 5.0)],
        [(0.59, 8.0), (0.60, 4.0)], decision_now,
        epoch="epoch-1", seq=1)
    window.on_book_snapshot(
        "down-token", [(0.41, 10.0), (0.40, 5.0)],
        [(0.45, 8.0), (0.46, 4.0)], decision_now,
        epoch="epoch-1", seq=1)
    assert window.state is WindowState.ACTIVE
    runner._active = window
    runner._last_book_update = {
        "up-token": decision_now, "down-token": decision_now,
    }
    runner._trade_volume[window.window_id] = 1000.0
    for index in range(65):
        timestamp = decision_now - timedelta(seconds=64 - index)
        runner._spot.add(timestamp, 100.0, "binance")
        runner._spot.add(timestamp, 100.0, "coinbase")

    async def scenario():
        runner._stop_event = asyncio.Event()
        try:
            await runner._maybe_decide(decision_now)
            decision_a = runner._latest_decisions["A"]
            assert "calibration_sample_too_small" not in decision_a.reasons
            assert decision_a.action == "BUY"
            context = runner._latest_calibration["A"]
            assert context["source"] == "validation_2026-09-18"
            assert context["bucket"] == 2
            assert context["frozen_observations"] == 100
            assert context["live_bucket_observations"] == 0

            status = store._conn.execute(
                "SELECT detail_json FROM status_events WHERE engine='A' "
                "ORDER BY id DESC LIMIT 1").fetchone()
            detail = json.loads(status[0])
            assert detail["calibration"]["source"] == "validation_2026-09-18"

            window.on_market_outcome("up", decision_now + timedelta(seconds=1))
            runner._settle_window(window, decision_now + timedelta(seconds=1))
            assert runner._live_bucket_stats["A"][2] == {
                "observations": 1, "wins": 1,
            }
            runner._settle_window(window, decision_now + timedelta(seconds=2))
            assert runner._live_bucket_stats["A"][2] == {
                "observations": 1, "wins": 1,
            }
        finally:
            await _cancel_runner_tasks(runner)

    try:
        asyncio.run(scenario())
    finally:
        store.close()


def test_runner_live_warmup_keeps_empty_gate_and_tracks_buckets(tmp_path):
    runner, store = _make_runner(tmp_path, calibration_mode="live_warmup")
    try:
        gate, context = runner._calibration_for("A", 0.45)
        assert gate.observations == 0 and gate.wins == 0
        assert context["source"] is None
        assert context["bucket"] == 2
        assert runner.calibrator is None
    finally:
        store.close()
