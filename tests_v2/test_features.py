from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone

import pytest

from crossedge_v2.features import (
    FeatureConfig,
    FeatureTracker,
    infer_trade_direction,
)
from crossedge_v2.timeutil import parse_utc


START = parse_utc("2026-09-15T12:00:00Z")
CLOSE = parse_utc("2026-09-15T12:05:00Z")


def _tracker(**overrides):
    cfg = FeatureConfig(**overrides) if overrides else FeatureConfig()
    return FeatureTracker(
        config=cfg,
        market_id="m1",
        window_start=START,
        close_timestamp=CLOSE,
        strike=100.0,
        equality_resolves_up=True,
    )


def _add_spot_path(tracker, start=START, seconds=310, base=100.0):
    for i in range(seconds):
        ts = start + timedelta(seconds=i)
        # Deterministic trend plus small wave.
        price = base + 0.02 * i + math.sin(i / 7.0)
        tracker.add_spot(
            timestamp=ts,
            value=price,
            source="chainlink_btc_usd",
            received_timestamp=ts + timedelta(milliseconds=250),
        )
    return base + 0.02 * (seconds - 1) + math.sin((seconds - 1) / 7.0)


def test_features_are_causal_under_truncated_history_and_future_appends():
    tracker = _tracker()
    _add_spot_path(tracker)
    as_of = START + timedelta(seconds=150)
    tracker.add_book(
        [(0.60, 10.0), (0.59, 25.0), (0.58, 40.0)],
        [(0.63, 8.0), (0.64, 20.0)],
        timestamp=as_of,
    )
    tracker.add_trade(as_of - timedelta(seconds=2), 0.63, 4.0, side=None)
    before = tracker.snapshot(as_of, token_id="yes").to_dict()

    # Appending future observations must not change the historical snapshot.
    for j in range(1, 30):
        ts = as_of + timedelta(seconds=j)
        tracker.add_spot(ts, 500.0 + j, source="chainlink_btc_usd")
        tracker.add_book(
            [(0.10, 1.0)],
            [(0.11, 1.0)],
            timestamp=ts,
        )
        tracker.add_trade(ts, 0.11, 1000.0, side="BUY")
    after = tracker.snapshot(as_of, token_id="yes").to_dict()
    assert before == after

    # Recomputing on a freshly truncated history gives identical values.
    fresh = _tracker()
    _add_spot_path(fresh)
    fresh.add_book(
        [(0.60, 10.0), (0.59, 25.0), (0.58, 40.0)],
        [(0.63, 8.0), (0.64, 20.0)],
        timestamp=as_of,
    )
    fresh.add_trade(as_of - timedelta(seconds=2), 0.63, 4.0, side=None)
    assert fresh.snapshot(as_of, token_id="yes").to_dict() == before


def test_returns_volatility_mean_reversion_and_explicit_horizon_units():
    tracker = _tracker(
        windows=(1, 5, 15, 30, 60),
        ewma_lambda=0.94,
        ema_span=10,
        zscore_window=20,
    )
    # Exact geometric path: +0.001 log return every second.
    for i in range(125):
        ts = START + timedelta(seconds=i)
        tracker.add_spot(ts, 100.0 * math.exp(0.001 * i), source="chainlink_btc_usd")
    as_of = START + timedelta(seconds=120)
    snap = tracker.snapshot(as_of, token_id="yes")
    assert snap.returns[60] == pytest.approx(0.06, abs=1e-9)
    assert snap.returns[30] == pytest.approx(0.03, abs=1e-9)
    assert snap.returns[60] is not None
    assert snap.ewma_volatility_per_second is not None
    assert snap.ewma_volatility_per_second > 0.0
    assert snap.realized_volatility[60] == pytest.approx(0.001, rel=0.2)
    tau = snap.seconds_remaining
    assert 0.0 < tau <= 300.0
    assert snap.remaining_horizon_volatility == pytest.approx(
        snap.per_second_volatility * math.sqrt(tau)
    )
    assert snap.recent_move_vs_volatility is not None
    assert snap.rolling_std is not None and snap.rolling_std >= 0.0
    assert snap.zscore is not None
    assert snap.ema is not None and snap.ema_deviation is not None
    assert snap.reversal_frequency is not None and 0.0 <= snap.reversal_frequency <= 1.0
    assert snap.volatility_adjusted_distance is not None


def test_market_phases_and_settlement_time_fields():
    tracker = _tracker()
    for i in range(300):
        tracker.add_spot(START + timedelta(seconds=i), 100.0, source="chainlink_btc_usd")
    assert tracker.snapshot(START + timedelta(seconds=0)).phase == "initial_observation"
    assert tracker.snapshot(START + timedelta(seconds=180)).phase == "selective_opportunity"
    assert tracker.snapshot(START + timedelta(seconds=240)).phase == "settlement_sensitive"
    closing = tracker.snapshot(CLOSE - timedelta(seconds=30))
    assert closing.seconds_remaining == pytest.approx(30.0)
    assert closing.fraction_closing_window_observed == pytest.approx(0.5)
    assert closing.seconds_since_open == pytest.approx(270.0)
    assert closing.distance_from_strike == pytest.approx(0.0)


def test_order_book_obi_depth_spread_age_and_inconsistency_flag():
    tracker = _tracker()
    tracker.add_spot(START, 100.0, source="chainlink_btc_usd")
    t0 = START + timedelta(seconds=10)
    tracker.add_book([(0.60, 10.0), (0.55, 20.0)], [(0.64, 5.0)], timestamp=t0)
    snap0 = tracker.snapshot(t0 + timedelta(seconds=5), token_id="yes")
    assert snap0.best_bid == 0.60
    assert snap0.best_ask == 0.64
    assert snap0.midpoint == pytest.approx(0.62)
    assert snap0.spread == pytest.approx(0.04)
    assert snap0.bid_depth == 10.0 and snap0.ask_depth == 5.0
    assert snap0.obi == pytest.approx((10.0 - 5.0) / (10.0 + 5.0))
    assert snap0.book_age_seconds == pytest.approx(5.0)
    assert snap0.level_depth["bids"][0] == (0.60, 10.0)
    assert snap0.level_depth["asks"][0] == (0.64, 5.0)

    # A crossed/locked book is flagged and invalidates dependent decisions.
    bad = START + timedelta(seconds=20)
    tracker.add_book([(0.70, 10.0)], [(0.68, 5.0)], timestamp=bad)
    snap_bad = tracker.snapshot(bad, token_id="yes")
    assert snap_bad.book_inconsistent is True
    assert snap_bad.data_valid is False
    assert "book_inconsistent" in snap_bad.critical_reasons


def test_trade_direction_inference_labels_estimated_and_flow_metrics():
    side, estimated = infer_trade_direction(0.64, best_bid=0.60, best_ask=0.64)
    assert (side, estimated) == ("BUY", True)
    side, estimated = infer_trade_direction(0.60, best_bid=0.60, best_ask=0.64)
    assert (side, estimated) == ("SELL", True)
    # Midpoint/inside-spread trade falls back to tick/previous-price rule.
    side, estimated = infer_trade_direction(
        0.62, best_bid=0.60, best_ask=0.64, previous_price=0.60
    )
    assert side in ("BUY", "SELL") and estimated is True

    tracker = _tracker()
    for i in range(60):
        tracker.add_spot(START + timedelta(seconds=i), 100.0, source="chainlink_btc_usd")
    t = START + timedelta(seconds=30)
    tracker.add_book([(0.60, 10.0)], [(0.64, 10.0)], timestamp=t)
    tracker.add_trade(t, 0.64, 3.0, side=None)
    tracker.add_trade(t + timedelta(seconds=1), 0.60, 5.0, side=None)
    tracker.add_trade(t + timedelta(seconds=2), 0.50, 2.0, side="SELL")
    snap = tracker.snapshot(t + timedelta(seconds=3), token_id="yes")
    assert snap.trade_direction_estimated is True
    assert snap.aggressive_buy_volume >= 3.0
    assert snap.aggressive_sell_volume >= 5.0
    assert snap.trade_count == 3
    assert snap.trade_intensity > 0.0
    assert snap.avg_trade_size == pytest.approx((3.0 + 5.0 + 2.0) / 3.0)
    assert -1.0 <= snap.trade_imbalance <= 1.0


def test_data_quality_staleness_and_source_separation_chainlink_vs_proxy():
    chain = _tracker()
    chain.add_spot(
        START + timedelta(seconds=10),
        100.0,
        source="chainlink_btc_usd",
        received_timestamp=START + timedelta(seconds=10, milliseconds=400),
    )
    good = chain.snapshot(START + timedelta(seconds=11), token_id="yes")
    assert good.data_valid is True
    assert good.availability["settlement_reference_available"] is True
    assert good.availability["proxy_shadow_available"] is False
    assert good.source_to_receive_delay_seconds == pytest.approx(0.4)

    stale = chain.snapshot(START + timedelta(seconds=120), token_id="yes")
    assert stale.feed_age_seconds == pytest.approx(109.6)
    assert stale.data_valid is False
    assert "stale_reference_feed" in stale.critical_reasons

    proxy = FeatureTracker(
        config=FeatureConfig(),
        market_id="m1",
        window_start=START,
        close_timestamp=CLOSE,
        strike=100.0,
        equality_resolves_up=True,
        reference_role="proxy_shadow",
    )
    proxy.add_spot(START + timedelta(seconds=10), 100.0, source="binance_coinbase_twap60_proxy")
    snap = proxy.snapshot(START + timedelta(seconds=11), token_id="yes")
    assert snap.availability["settlement_reference_available"] is False
    assert snap.availability["proxy_shadow_available"] is True
    assert snap.reference_role == "proxy_shadow"
    assert snap.source == "binance_coinbase_twap60_proxy"
