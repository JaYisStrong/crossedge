from __future__ import annotations

import math
from datetime import timedelta

import pytest

from crossedge_v2.engine_a import (
    ChronologicalLogistic,
    EngineA,
    EngineAConfig,
)
from crossedge_v2.engine_b import (
    CalibrationGate,
    EngineB,
    EngineBConfig,
    MarketQuotes,
    TokenQuote,
)
from crossedge_v2.features import FeatureConfig, FeatureTracker
from crossedge_v2.metadata import FeeSchedule
from crossedge_v2.timeutil import parse_utc


START = parse_utc("2026-09-15T12:00:00Z")
CLOSE = START + timedelta(minutes=5)


def _fee(rate=0.05):
    return FeeSchedule(
        fees_enabled=True, rate=rate, exponent=1.0, taker_only=True,
        rebate_rate=0.0, verified=True, reasons=(), round_decimals=5,
    )


def _snapshot(*, as_of=CLOSE - timedelta(seconds=30), strike=100.0,
              prices=None, book=((0.54, 100.0),), asks=((0.56, 100.0),),
              source="chainlink_btc_usd", reference_role="settlement"):
    tracker = FeatureTracker(
        config=FeatureConfig(windows=(1, 5, 15, 30, 60), ema_span=10,
                             zscore_window=20),
        market_id="m1", window_start=START, close_timestamp=CLOSE,
        strike=strike, equality_resolves_up=True, reference_role=reference_role,
    )
    start = START - timedelta(seconds=90)
    for i in range(0, 390):
        ts = start + timedelta(seconds=i)
        if ts > as_of:
            break
        if prices is None:
            value = strike + 0.02 * i
        else:
            idx = min(i, len(prices) - 1)
            value = prices[idx]
        tracker.add_spot(ts, value, source=source,
                         received_timestamp=ts + timedelta(milliseconds=100))
    book_ts = as_of - timedelta(seconds=1)
    tracker.add_book(book, asks, timestamp=book_ts)
    return tracker.snapshot(as_of, token_id="up")


def _quotes(up_ask=0.56, up_bid=0.54, down_ask=0.46, down_bid=0.44,
            up_size=100.0, down_size=100.0):
    return MarketQuotes(
        market_id="m1",
        up=TokenQuote("up", up_bid, up_ask, up_size, up_size),
        down=TokenQuote("down", down_bid, down_ask, down_size, down_size),
        tick_size=0.01,
        min_order_size=5.0,
    )


def _b_config(**overrides):
    values = dict(
        min_remaining_seconds=10.0,
        max_remaining_seconds=60.0,
        absolute_min_remaining_seconds=5.0,
        min_abs_z=1.5,
        min_edge=0.02,
        max_spread=0.08,
        min_top_depth=5.0,
        max_entry_price=0.9,
        tail_mode="gaussian",
        calibration_min_observations=5,
        calibration_confidence=0.95,
        execution_mode="taker",
        taker_depth_fraction=0.5,
        slippage_per_share=0.0,
        adverse_selection_per_share=0.0,
        model_version="engine-b-test",
    )
    values.update(overrides)
    return EngineBConfig(**values)


def _b_engine(**overrides):
    return EngineB(_b_config(**overrides), fee_schedule=_fee())


def _calibration(observations=20, wins=16):
    return CalibrationGate(observations=observations, wins=wins)


def test_engine_b_gates_and_rejection_reasons():
    engine = _b_engine()
    snap = _snapshot()
    good = engine.decide(snap, _quotes(), calibration=_calibration(),
                         strike_agreement=True)
    assert good.action == "BUY"
    assert good.token_id in ("up", "down")
    assert good.execution_adjusted_edge >= 0.02
    assert good.liquidity_role == "taker"
    assert good.b1_probability is not None

    too_late = _snapshot(as_of=CLOSE - timedelta(seconds=5))
    late = engine.decide(too_late, _quotes(), calibration=_calibration(),
                         strike_agreement=True)
    assert late.action == "NO_TRADE"
    assert "inside_final_five_seconds" in late.reasons

    too_early = _snapshot(as_of=CLOSE - timedelta(seconds=90))
    early = engine.decide(too_early, _quotes(), calibration=_calibration(),
                          strike_agreement=True)
    assert early.action == "NO_TRADE"
    assert "outside_time_window" in early.reasons

    expensive = engine.decide(snap, _quotes(up_ask=0.99, down_ask=0.99),
                              calibration=_calibration(), strike_agreement=True)
    assert expensive.action == "NO_TRADE"
    assert "no_execution_edge" in expensive.reasons

    no_cal = engine.decide(snap, _quotes(), calibration=None,
                           strike_agreement=True)
    assert no_cal.action == "NO_TRADE"
    assert "calibration_unavailable" in no_cal.reasons

    thin = engine.decide(snap, _quotes(up_size=1.0, down_size=1.0),
                         calibration=_calibration(), strike_agreement=True)
    assert thin.action == "NO_TRADE"
    assert "insufficient_depth" in thin.reasons

    active = engine.decide(snap, _quotes(), calibration=_calibration(),
                           strike_agreement=True, active_order=True)
    assert active.action == "NO_TRADE"
    assert "conflicting_active_order" in active.reasons


def test_engine_b_data_invalid_and_proxy_is_never_settlement():
    engine = _b_engine()
    stale = _snapshot(as_of=CLOSE - timedelta(seconds=30))
    # Snapshot at the same time but with the last spot long in the past.
    tracker = FeatureTracker(
        config=FeatureConfig(), market_id="m1", window_start=START,
        close_timestamp=CLOSE, strike=100.0, equality_resolves_up=True,
    )
    t = CLOSE - timedelta(seconds=30)
    tracker.add_spot(START, 100.0, source="chainlink_btc_usd")
    stale = tracker.snapshot(t, token_id="up")
    invalid = engine.decide(stale, _quotes(), calibration=_calibration(),
                            strike_agreement=True)
    assert invalid.action == "DATA_INVALID"
    assert "stale_reference_feed" in invalid.reasons

    proxy = _snapshot(source="binance_coinbase_twap60_proxy",
                      reference_role="proxy_shadow")
    blocked = engine.decide(proxy, _quotes(), calibration=_calibration(),
                            strike_agreement=False)
    assert blocked.action == "DATA_INVALID"
    assert "spot_twap_strike_disagreement" in blocked.reasons
    allowed = engine.decide(proxy, _quotes(), calibration=_calibration(),
                            strike_agreement=True)
    assert allowed.action in ("BUY", "NO_TRADE")
    assert "proxy_shadow_model_input" in allowed.reasons
    assert "settlement_reference_unavailable" not in allowed.reasons


def test_engine_b_tail_handling_changes_probability_and_z_gate():
    base = _b_engine(tail_mode="gaussian")
    snap = _snapshot()
    d0 = base.decide(snap, _quotes(), calibration=_calibration(),
                     strike_agreement=True)
    wider = _b_engine(
        tail_mode="volatility_multiplier", tail_volatility_multiplier=1.5
    )
    d1 = wider.decide(snap, _quotes(), calibration=_calibration(),
                      strike_agreement=True)
    assert d1.tail_adjusted is True
    assert abs(d1.b1_z_adjusted) < abs(d0.b1_z_adjusted)
    heavy = _b_engine(tail_mode="student_t", student_t_df=4.0)
    d2 = heavy.decide(snap, _quotes(), calibration=_calibration(),
                      strike_agreement=True)
    assert d2.tail_adjusted is True
    assert 0.0 <= d2.probability_up <= 1.0
    with pytest.raises(ValueError):
        _b_config(tail_mode="magic")


def _a_config(**overrides):
    values = dict(
        ladder_step="A1",
        min_edge=0.02,
        max_spread=0.08,
        min_top_depth=5.0,
        max_disagreement=0.35,
        maker_margin=0.01,
        inventory_skew=0.0,
        inventory=0.0,
        min_fill_probability=0.05,
        execution_mode="maker",
        slippage_per_share=0.0,
        adverse_selection_per_share=0.0,
        model_version="engine-a-test",
    )
    values.update(overrides)
    return EngineAConfig(**values)


def _a_engine(**overrides):
    return EngineA(_a_config(**overrides), fee_schedule=_fee())


def test_engine_a_ladder_a0_a1_and_maker_first_selection():
    snap = _snapshot()
    a0 = _a_engine(ladder_step="A0").decide(
        snap, _quotes(), fill_probability=0.5, calibration=_calibration()
    )
    assert a0.model_step == "A0"
    assert a0.fair_value == pytest.approx(snap.midpoint)

    a1 = _a_engine(
        ladder_step="A1", max_disagreement=0.6,
        calibration_min_observations=5,
    ).decide(
        snap, _quotes(), fill_probability=0.5, calibration=_calibration()
    )
    assert a1.model_step == "A1"
    assert a1.fair_value == pytest.approx(snap.b1_probability_up)
    assert a1.action == "BUY"
    assert a1.liquidity_role == "maker"
    assert a1.executable_price <= snap.best_bid
    assert a1.executable_price < snap.best_ask

    no_fill_prob = _a_engine(ladder_step="A1").decide(
        snap, _quotes(), fill_probability=None, calibration=_calibration()
    )
    assert no_fill_prob.action == "NO_TRADE"
    assert "fill_probability_unavailable" in no_fill_prob.reasons

    crossing = _a_engine(
        ladder_step="A1", maker_margin=-0.10, max_disagreement=0.6,
        calibration_min_observations=5,
    ).decide(
        snap, _quotes(), fill_probability=0.5, calibration=_calibration()
    )
    assert crossing.action == "NO_TRADE"
    assert "post_only_would_cross" in crossing.reasons


def test_engine_a_disagreement_and_missing_models_block_trading():
    snap = _snapshot()
    blocked = _a_engine(ladder_step="A4", max_disagreement=0.01).decide(
        snap, _quotes(), fill_probability=0.5, calibration=_calibration()
    )
    assert blocked.action == "NO_TRADE"
    # A4 without fitted component models is never silently downgraded.
    assert "momentum_model_unavailable" in blocked.reasons
    assert "mean_reversion_model_unavailable" in blocked.reasons
    assert "meta_model_unavailable" in blocked.reasons


def test_chronological_logistic_never_uses_future_labels_or_unordered_rows():
    rows = []
    for i in range(30):
        ts = START + timedelta(seconds=i)
        features = {"x": float(i % 5) - 2.0, "y": 0.1 * i}
        label = 1 if (i % 5) >= 3 else 0
        rows.append((ts, features, label))
    model = ChronologicalLogistic(("x", "y"), learning_rate=0.2, l2=0.001)
    past_predictions = []
    for ts, features, label in rows[:20]:
        past_predictions.append(model.predict(features))
        model.update(ts, features, label)
    coefficients = model.coefficients
    # Replaying the same prefix plus future rows reproduces the past exactly.
    model2 = ChronologicalLogistic(("x", "y"), learning_rate=0.2, l2=0.001)
    replay = []
    for ts, features, label in rows[:20]:
        replay.append(model2.predict(features))
        model2.update(ts, features, label)
    assert replay == pytest.approx(past_predictions)
    assert model2.coefficients == pytest.approx(coefficients)
    for ts, features, label in rows[20:]:
        model2.update(ts, features, label)
    assert model2.coefficients != pytest.approx(coefficients)

    with pytest.raises(ValueError):
        model.update(START, {"x": 1.0, "y": 1.0}, 1)
    with pytest.raises(ValueError):
        model.update(START + timedelta(seconds=100), {"x": 1.0}, 1)
    with pytest.raises(ValueError):
        ChronologicalLogistic(("x",), learning_rate=-1.0)


def test_engine_a_a2_uses_trained_momentum_probability_not_handpicked():
    snap = _snapshot()
    model = ChronologicalLogistic(EngineA.momentum_feature_names(),
                                  learning_rate=0.2, l2=0.001)
    for i in range(80):
        ts = START + timedelta(seconds=i)
        # Synthetic separable relationship driven by a short-horizon return.
        value = 1.0 if i % 3 else -1.0
        features = {name: 0.0 for name in EngineA.momentum_feature_names()}
        features["return_5s"] = value
        model.update(ts, features, 1 if value > 0 else 0)
    engine = _a_engine(ladder_step="A2")
    decision = engine.decide(
        snap, _quotes(), fill_probability=0.5, calibration=_calibration(),
        momentum_model=model,
    )
    assert decision.model_step == "A2"
    assert decision.momentum_probability is not None
    assert 0.0 <= decision.momentum_probability <= 1.0
    assert decision.fair_value == pytest.approx(decision.momentum_probability)
    assert "no_coefficients_hardcoded" in decision.assumptions


def test_decision_logs_are_json_serializable_and_deterministic():
    import json

    snap = _snapshot()
    engine = _b_engine()
    d1 = engine.decide(snap, _quotes(), calibration=_calibration(),
                       strike_agreement=True)
    d2 = engine.decide(snap, _quotes(), calibration=_calibration(),
                       strike_agreement=True)
    assert d1.to_dict() == d2.to_dict()
    assert d1.decision_id == d2.decision_id
    payload = d1.to_dict()
    assert json.loads(json.dumps(payload)) == payload
    for key in (
        "decision_id", "timestamp", "market_id", "engine", "model_version",
        "probability_up", "fair_value", "theoretical_edge",
        "execution_adjusted_edge", "action", "rejection_reasons", "gates",
    ):
        assert key in payload


def test_student_t_cdf_matches_known_values_and_symmetry():
    from crossedge_v2.engine_b import student_t_cdf

    assert student_t_cdf(0.0, 10.0) == pytest.approx(0.5)
    assert student_t_cdf(2.228, 10.0) == pytest.approx(0.975, abs=5e-4)
    assert student_t_cdf(-2.228, 10.0) == pytest.approx(0.025, abs=5e-4)
    for value in (-3.0, -1.0, 0.0, 1.0, 3.0):
        assert student_t_cdf(value, 6.0) + student_t_cdf(-value, 6.0) \
            == pytest.approx(1.0)
    assert student_t_cdf(1.0, 4.0) < student_t_cdf(2.0, 4.0) \
        < student_t_cdf(3.0, 4.0)
    with pytest.raises(ValueError):
        student_t_cdf(0.0, 0.0)
