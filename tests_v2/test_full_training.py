from __future__ import annotations

import math

import pytest

from crossedge_v2.full_analysis import (
    apply_platt,
    calibrate_fill_probability,
    chronological_split,
    fit_platt,
    probability_metrics,
    raw_maker_fill_probability,
    tail_bucket_summary,
)


DATES = [
    "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18", "2026-09-19",
]


def test_chronological_split_is_ordered_disjoint_and_purged():
    split = chronological_split(DATES)
    assert split.train == tuple(DATES[:3])
    assert split.validation == (DATES[3],)
    assert split.test == (DATES[4],)
    assert not set(split.train) & set(split.validation)
    assert not set(split.validation) & set(split.test)
    with pytest.raises(ValueError):
        chronological_split(DATES[:4])
    with pytest.raises(ValueError):
        chronological_split(DATES + ["2026-11-28"])


def test_platt_scaling_is_monotonic_and_improves_brier_on_holdout():
    rows = []
    for i in range(400):
        x = -3.0 + 6.0 * i / 399.0
        true_p = 1.0 / (1.0 + math.exp(-(1.6 * x - 0.3)))
        label = 1 if ((i * 37) % 100) / 100.0 < true_p else 0
        rows.append((x, label))
    params = fit_platt(rows)
    assert params.slope > 0.0
    assert apply_platt(params, 10.0) > apply_platt(params, -10.0)
    holdout = []
    for i in range(200):
        x = -3.0 + 6.0 * i / 199.0
        true_p = 1.0 / (1.0 + math.exp(-(1.6 * x - 0.3)))
        label = 1 if ((i * 53) % 100) / 100.0 < true_p else 0
        holdout.append((x, label))
    raw_brier = sum((1 / (1 + math.exp(-x)) - y) ** 2 for x, y in holdout) / len(holdout)
    calibrated = sum((apply_platt(params, x) - y) ** 2 for x, y in holdout) / len(holdout)
    assert calibrated < raw_brier
    with pytest.raises(ValueError):
        fit_platt([])


def test_probability_metrics_and_tail_buckets_known_values():
    probabilities = [0.8, 0.2, 0.7, 0.4]
    outcomes = [1, 0, 1, 0]
    metrics = probability_metrics(probabilities, outcomes, bins=10)
    expected_brier = ((0.8 - 1) ** 2 + (0.2 - 0) ** 2 + (0.7 - 1) ** 2 + (0.4 - 0) ** 2) / 4
    assert metrics["brier_score"] == pytest.approx(expected_brier)
    assert metrics["log_loss"] > 0.0
    assert 0.0 <= metrics["expected_calibration_error"] <= 1.0
    buckets = tail_bucket_summary(probabilities, outcomes, bin_count=5)
    assert sum(item["count"] for item in buckets) == 4
    for item in buckets:
        assert 0.0 <= item["wilson_lower"] <= item["empirical_win_rate"] <= 1.0
    with pytest.raises(ValueError):
        probability_metrics([0.5], [2])


def test_raw_fill_probability_is_causal_bounded_and_monotonic():
    empty = raw_maker_fill_probability(
        recent_trade_volume=0.0, queue_ahead=10.0, min_order_size=5.0,
        horizon_seconds=30.0, observation_seconds=60.0,
    )
    assert empty == 0.0
    low = raw_maker_fill_probability(
        recent_trade_volume=100.0, queue_ahead=50.0, min_order_size=5.0,
        horizon_seconds=30.0, observation_seconds=60.0,
    )
    high = raw_maker_fill_probability(
        recent_trade_volume=300.0, queue_ahead=50.0, min_order_size=5.0,
        horizon_seconds=30.0, observation_seconds=60.0,
    )
    deeper = raw_maker_fill_probability(
        recent_trade_volume=100.0, queue_ahead=150.0, min_order_size=5.0,
        horizon_seconds=30.0, observation_seconds=60.0,
    )
    assert 0.0 <= low <= high <= 1.0
    assert deeper < low
    with pytest.raises(ValueError):
        raw_maker_fill_probability(
            recent_trade_volume=-1.0, queue_ahead=1.0, min_order_size=5.0,
            horizon_seconds=30.0, observation_seconds=60.0,
        )


def test_fill_probability_calibration_improves_brier():
    rows = []
    for i in range(300):
        raw = i / 299.0
        true_p = min(0.95, max(0.02, raw ** 2))
        label = 1 if ((i * 41) % 100) / 100.0 < true_p else 0
        rows.append((raw, label))
    calibration = calibrate_fill_probability(rows)
    assert calibration.params is not None
    assert calibration.raw_brier is not None
    assert calibration.calibrated_brier is not None
    assert calibration.calibrated_brier <= calibration.raw_brier
    assert 0.0 <= calibration.predict(0.5) <= 1.0
    with pytest.raises(ValueError):
        calibrate_fill_probability([])


def test_maker_and_taker_paper_fill_simulation_with_markouts():
    from datetime import timedelta

    from crossedge_v2.broker import BrokerConfig
    from crossedge_v2.features import FeatureConfig, FeatureTracker
    from crossedge_v2.full_analysis import (
        simulate_maker_order,
        simulate_taker_order,
    )
    from crossedge_v2.full_training import (
        BookView, MarketWindow, SnapshotRecord, TradeTick,
    )
    from crossedge_v2.metadata import FeeSchedule
    from crossedge_v2.timeutil import parse_utc

    start = parse_utc("2026-09-15T12:00:00Z")
    close = start + timedelta(minutes=5)
    fee = FeeSchedule(
        fees_enabled=True, rate=0.05, exponent=1.0, taker_only=True,
        rebate_rate=0.0, verified=True, reasons=(), round_decimals=5,
    )
    tracker = FeatureTracker(
        config=FeatureConfig(), market_id="m1", window_start=start,
        close_timestamp=close, strike=100.0, equality_resolves_up=True,
    )
    for i in range(0, 130):
        ts = start - timedelta(seconds=120) + timedelta(seconds=i)
        tracker.add_spot(ts, 100.0 + i * 0.01, source="chainlink_btc_usd",
                         received_timestamp=ts + timedelta(milliseconds=100))
    target = start + timedelta(seconds=100)
    tracker.add_book([(0.59, 100.0)], [(0.61, 100.0)], timestamp=target - timedelta(seconds=1))
    feature = tracker.snapshot(target, token_id="up")
    market = MarketWindow(
        date="2026-09-15", epoch=int(start.timestamp()), condition_id="m1",
        slug="btc-updown-5m-x", window_start=start, close_timestamp=close,
        up_token_id="up", down_token_id="down", tick_size=0.01,
        min_order_size=5.0, fee_schedule=fee, strike=100.0, outcome="up",
        settlement_status="settled", stratum="verified", verified=True,
        provisional_start_ref=False, equality_resolves_up=True,
    )
    up_book = BookView(((0.59, 100.0),), ((0.61, 100.0),),
                       target - timedelta(seconds=1))
    down_book = BookView(((0.39, 100.0),), ((0.41, 100.0),),
                         target - timedelta(seconds=1))
    trades = tuple(
        TradeTick(float(i), "up", 0.57, 40.0, "SELL") for i in range(1, 6)
    )
    mids = {
        "up": tuple((float(i), 0.60 + i * 0.001) for i in range(0, 40)),
        "down": tuple((float(i), 0.40 - i * 0.001) for i in range(0, 40)),
    }
    record = SnapshotRecord(
        date="2026-09-15", market=market, tau_seconds=60.0, target=target,
        feature=feature, up_book=up_book, down_book=down_book,
        trades_after=trades, mid_series=mids,
    )
    broker_config = BrokerConfig(
        latency_ms=100.0, queue_model="conservative", queue_fraction=1.0,
        cancellation_uncertainty_shares=2.0, min_order_size=5.0,
        tick_size=0.01, max_order_lifetime_seconds=30.0,
    )
    maker = simulate_maker_order(record, "up", 0.58, 5.0, broker_config)
    assert maker["filled"] is True
    assert maker["shares"] == pytest.approx(5.0)
    assert {"+1s", "+5s", "+30s", "settlement"} <= set(maker["markouts"])
    assert maker["pnl_usd"] == pytest.approx(5.0 * (1.0 - 0.58))

    taker = simulate_taker_order(record, "up", 5.0, broker_config)
    assert taker["filled"] is True
    assert taker["shares"] == pytest.approx(5.0)
    assert taker["average_price"] == pytest.approx(0.61)
    assert taker["fee_usd"] > 0.0
    assert taker["pnl_usd"] == pytest.approx(5.0 * (1.0 - 0.61) - taker["fee_usd"])


def test_platt_fit_stays_stable_for_concentrated_logits_and_mixed_labels():
    rows = [(20.0, 1 if i % 4 == 0 else 0) for i in range(400)]
    rows += [(0.5, 0) for _ in range(20)]
    params = fit_platt(rows)
    assert abs(params.slope) < 100.0
    base = sum(y for _, y in rows) / len(rows)
    base_brier = sum((base - y) ** 2 for _, y in rows) / len(rows)
    calibrated = sum((apply_platt(params, x) - y) ** 2 for x, y in rows) / len(rows)
    assert calibrated <= base_brier + 0.01
