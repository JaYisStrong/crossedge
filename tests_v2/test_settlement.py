from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from crossedge_v2.holdout import HoldoutGuard
from crossedge_v2.settlement import (
    CHAINLINK_SOURCES,
    ReferenceObservation,
    SettlementConfig,
    SettlementMarket,
    load_settlement_config,
    settle_market,
    summarize_settlement_strata,
)
from crossedge_v2.storage import SQLiteStore, storage_paths
from crossedge_v2.timeutil import format_utc, parse_utc

ROOT = Path(__file__).resolve().parents[1]
START = parse_utc("2026-12-19T12:00:00Z")
CLOSE = parse_utc("2026-12-19T12:05:00Z")


def _guard(tmp_path: Path) -> HoldoutGuard:
    path = tmp_path / "holdout.json"
    path.write_text(json.dumps({
        "dataset": "test", "holdout_start": "2026-11-01",
        "holdout_end": "2026-11-03",
        "dates": ["2026-11-01", "2026-11-02", "2026-11-03"],
    }), encoding="utf-8")
    return HoldoutGuard.load(path)


def _config(**overrides) -> SettlementConfig:
    values = dict(
        model="twap60_final_window",
        reference_source="chainlink_btc_usd",
        window_seconds=60.0,
        max_gap_seconds=2.0,
        boundary_tolerance_seconds=1.0,
        equality_resolves_up=True,
        admit_provisional_legacy=True,
        model_verified=True,
        reference_source_verified=True,
    )
    values.update(overrides)
    return SettlementConfig(**values)


def _market(*, start=START, close=CLOSE, model="twap60_final_window",
            equality=True, rule_verified=True, provisional=False,
            market_id="m1", lookback=60.0) -> SettlementMarket:
    return SettlementMarket(
        market_id=market_id,
        window_start=start,
        close_timestamp=close,
        settlement_model=model,
        equality_resolves_up=equality,
        rule_verified=rule_verified,
        provisional_start_ref=provisional,
        twap_lookback_seconds=lookback,
    )


def _series(start, end, values, source="chainlink_btc_usd"):
    """One observation per second on half-open [start, end)."""
    out = []
    count = int((end - start).total_seconds())
    for i in range(count):
        value = values[i % len(values)] if isinstance(values, (list, tuple)) else values
        out.append(ReferenceObservation(
            source=source,
            timestamp=start + timedelta(seconds=i),
            value=float(value),
            received_timestamp=start + timedelta(seconds=i, milliseconds=350),
        ))
    return out


def _round_obs(strike=100.0, closing=101.0, *, start=START, close=CLOSE,
               source="chainlink_btc_usd"):
    return (
        _series(start - timedelta(seconds=60), start, strike, source)
        + _series(close - timedelta(seconds=60), close, closing, source)
    )


def test_config_is_loaded_strictly_from_phase2_config():
    config = load_settlement_config(ROOT / "config" / "v2" / "settlement.json")
    assert config.model == "twap60_final_window"
    assert config.reference_source == "chainlink_btc_usd"
    assert config.window_seconds == 60.0
    assert config.max_gap_seconds == 2.0
    assert config.boundary_tolerance_seconds == 1.0
    assert config.equality_resolves_up is True
    assert config.admit_provisional_legacy is True
    assert "chainlink_btc_usd" in CHAINLINK_SOURCES
    assert "binance_spot" not in CHAINLINK_SOURCES

    bad = json.loads((ROOT / "config" / "v2" / "settlement.json").read_text())
    bad["model"] = "made_up_model"
    path = ROOT / "tests_v2" / "_tmp_bad_settlement_config.json"
    try:
        path.write_text(json.dumps(bad), encoding="utf-8")
        with pytest.raises(ValueError):
            load_settlement_config(path)
    finally:
        path.unlink(missing_ok=True)


def test_config_validation_rejects_unverified_or_non_chainlink_settlement():
    with pytest.raises(ValueError):
        _config(reference_source="binance_spot")
    with pytest.raises(ValueError):
        _config(model="not_a_model")
    with pytest.raises(ValueError):
        _config(window_seconds=30.0)
    with pytest.raises(ValueError):
        _config(max_gap_seconds=0.0)
    with pytest.raises(ValueError):
        _config(model_verified=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        _market(close=START)  # close must follow open


def test_settles_up_on_equality_and_above_verified_flags():
    up_equal = settle_market(_market(), _round_obs(100.0, 100.0), _config())
    assert up_equal.status == "settled"
    assert up_equal.outcome == "up" and up_equal.outcome_value == 1
    assert up_equal.strike == 100.0
    assert up_equal.reference_value == 100.0
    assert up_equal.verified is True
    assert up_equal.provisional_start_ref is False
    assert up_equal.stratum == "verified"
    assert up_equal.data_quality_status == "ok"
    assert up_equal.training_eligible is True
    assert up_equal.closing_observation_count == 60
    assert up_equal.opening_observation_count == 60
    assert len(up_equal.closing_observations) == 60
    assert up_equal.reasons == ()

    up_above = settle_market(_market(), _round_obs(100.0, 101.0), _config())
    assert up_above.outcome == "up"
    assert up_above.reference_value == 101.0

    down = settle_market(_market(), _round_obs(100.0, 99.0), _config())
    assert down.outcome == "down" and down.outcome_value == 0
    assert down.verified is True

    record = down.to_record()
    assert record["outcome"] == "down"
    assert record["verified"] == 1
    assert record["strike"] == 100.0
    assert record["reference_value"] == 99.0
    assert json.loads(record["raw_observations_json"])["closing_observation_count"] == 60
    assert down.settlement_id == settle_market(_market(), _round_obs(100.0, 99.0), _config()).settlement_id


def test_equality_down_when_rule_says_so_and_spot_at_close_model():
    down_equal = settle_market(
        _market(equality=False), _round_obs(100.0, 100.0), _config()
    )
    assert down_equal.outcome == "down"
    assert down_equal.verified is True

    spot_obs = [
        ReferenceObservation("chainlink_btc_usd", START, 100.0),
        ReferenceObservation("chainlink_btc_usd", CLOSE, 100.5),
    ]
    spot_market = _market(model="spot_at_close")
    cfg = _config(model="spot_at_close")
    result = settle_market(spot_market, spot_obs, cfg)
    assert result.status == "settled"
    assert result.outcome == "up"
    assert result.strike == 100.0 and result.reference_value == 100.5
    assert result.opening_observation_count == 1
    assert result.closing_observation_count == 1

    incomplete = settle_market(spot_market, spot_obs[:1], cfg)
    assert incomplete.status == "settlement_data_incomplete"
    assert incomplete.outcome is None


def test_missing_window_is_incomplete_not_interpolated_or_substituted():
    observations = _round_obs(100.0, 101.0)
    partial = [o for o in observations if o.timestamp < CLOSE - timedelta(seconds=20)]
    result = settle_market(_market(), partial, _config())
    assert result.status == "settlement_data_incomplete"
    assert result.outcome is None and result.outcome_value is None
    assert result.verified is False and result.training_eligible is False
    assert result.data_quality_status == "settlement_data_incomplete"
    assert "closing_window_incomplete" in result.reasons
    assert result.closing_observation_count == 40
    assert len(result.closing_observations) == 40
    assert result.closing_last_timestamp == CLOSE - timedelta(seconds=21)
    assert result.reference_value is None
    assert result.strike == 100.0  # opening side was reconstructable

    no_close = [o for o in observations if o.timestamp < CLOSE - timedelta(seconds=60)]
    result2 = settle_market(_market(), no_close, _config())
    assert result2.status == "settlement_data_incomplete"
    assert result2.outcome is None and result2.closing_observation_count == 0
    assert "closing_window_incomplete" in result2.reasons
    assert result2.closing_observations == ()

    missing_open = [o for o in observations if o.timestamp >= START]
    result3 = settle_market(_market(), missing_open, _config())
    assert result3.status == "settlement_data_incomplete"
    assert "strike_window_incomplete" in result3.reasons
    assert result3.opening_observation_count == 0
    assert result3.outcome is None


def test_ignores_future_observations_and_non_chainlink_sources():
    base = _round_obs(100.0, 101.0)
    future = [
        ReferenceObservation("chainlink_btc_usd", CLOSE + timedelta(seconds=1), 1.0),
        ReferenceObservation("chainlink_btc_usd", CLOSE + timedelta(minutes=4), 999.0),
    ]
    contaminated = settle_market(_market(), base + future, _config())
    clean = settle_market(_market(), base, _config())
    assert contaminated.outcome == clean.outcome == "up"
    assert contaminated.reference_value == clean.reference_value == 101.0
    assert contaminated.closing_observation_count == clean.closing_observation_count == 60

    non_chainlink = _round_obs(100.0, 150.0, source="binance_spot")
    result = settle_market(_market(), non_chainlink, _config())
    assert result.status == "settlement_data_incomplete"
    assert result.outcome is None
    assert result.ignored_non_reference_observations == 120
    assert "no_reference_observations_for_windows" in result.reasons


def test_duplicate_timestamps_and_out_of_order_are_handled_without_double_counting():
    observations = _round_obs(100.0, 101.0)
    baseline = settle_market(_market(), observations, _config())
    shuffled = list(reversed(observations))
    reordered = settle_market(_market(), shuffled, _config())
    assert reordered.outcome == baseline.outcome
    assert reordered.reference_value == baseline.reference_value
    assert reordered.closing_observation_count == baseline.closing_observation_count
    assert baseline.out_of_order_observations is False
    assert reordered.out_of_order_observations is True
    assert reordered.verified is True

    target = observations[-1]
    same_duplicate = ReferenceObservation(target.source, target.timestamp, target.value)
    deduped = settle_market(_market(), observations + [same_duplicate], _config())
    assert deduped.status == "settled"
    assert deduped.closing_observation_count == 60
    assert deduped.duplicate_timestamp_count == 1
    assert deduped.reference_value == baseline.reference_value
    assert deduped.verified is True

    conflict = ReferenceObservation(target.source, target.timestamp, target.value + 5.0)
    bad = settle_market(_market(), observations + [conflict], _config())
    assert bad.status == "invalid"
    assert bad.outcome is None and bad.verified is False
    assert bad.training_eligible is False
    assert bad.data_quality_status == "invalid"
    assert "conflicting_duplicate_timestamps" in bad.reasons


def test_utc_day_boundary_and_back_to_back_market_rollover_no_leakage():
    late_start = parse_utc("2026-12-18T23:57:00Z")
    late_close = late_start + timedelta(seconds=300)
    rollover = settle_market(
        _market(start=late_start, close=late_close),
        _round_obs(100.0, 100.5, start=late_start, close=late_close),
        _config(),
    )
    assert rollover.status == "settled" and rollover.outcome == "up"
    assert rollover.opening_observations[0][0].date().isoformat() == "2026-12-18"
    assert rollover.closing_observations[0][0].date().isoformat() == "2026-12-19"

    # Market A closes at 12:05; market B opens immediately at 12:05.
    first = _market(market_id="A")
    second = _market(market_id="B", start=CLOSE, close=CLOSE + timedelta(seconds=300))
    observations = _round_obs(100.0, 101.0) + _series(
        CLOSE + timedelta(seconds=240), CLOSE + timedelta(seconds=300), 99.0
    )
    result_a = settle_market(first, observations, _config())
    result_b = settle_market(second, observations, _config())
    assert result_a.outcome == "up" and result_a.strike == 100.0
    assert result_a.reference_value == 101.0
    assert result_b.strike == 101.0  # B start TWAP is A's closing window
    assert result_b.reference_value == 99.0
    assert result_b.outcome == "down"
    assert result_a.settlement_id != result_b.settlement_id


def test_legacy_provisional_rule_is_admitted_for_training_but_never_verified_pool():
    market = _market(provisional=True, rule_verified=False)
    result = settle_market(market, _round_obs(100.0, 100.0), _config())
    assert result.status == "settled"
    assert result.outcome == "up"  # equality Up under D4 60-second start TWAP
    assert result.verified is False
    assert result.provisional_start_ref is True
    assert result.stratum == "legacy_provisional"
    assert result.data_quality_status == "provisional"
    assert result.training_eligible is True
    assert result.to_record()["verified"] == 0

    blocked = settle_market(
        market, _round_obs(100.0, 100.0), _config(admit_provisional_legacy=False)
    )
    assert blocked.status == "invalid"
    assert blocked.outcome is None and blocked.verified is False
    assert "provisional_not_admitted" in blocked.reasons
    assert blocked.training_eligible is False

    unverified = settle_market(
        _market(rule_verified=False, provisional=False),
        _round_obs(100.0, 100.0),
        _config(),
    )
    assert unverified.status == "invalid"
    assert unverified.outcome is None
    assert "rule_unverified" in unverified.reasons


def test_model_mismatch_and_unverified_config_do_not_mix_or_fallback():
    mismatch = settle_market(
        _market(), _round_obs(100.0, 101.0), _config(model="spot_at_close")
    )
    assert mismatch.status == "invalid" and mismatch.outcome is None
    assert "settlement_model_mismatch" in mismatch.reasons

    bad_lookback = settle_market(
        _market(lookback=30.0), _round_obs(100.0, 101.0), _config()
    )
    assert bad_lookback.status == "invalid"
    assert "twap_lookback_mismatch" in bad_lookback.reasons

    unverified_cfg = settle_market(
        _market(), _round_obs(100.0, 101.0), _config(reference_source_verified=False)
    )
    assert unverified_cfg.status == "invalid"
    assert unverified_cfg.outcome is None
    assert "settlement_config_unverified" in unverified_cfg.reasons


def test_stratified_summary_keeps_verified_and_provisional_separate_and_persists_record(tmp_path):
    verified = settle_market(_market(market_id="v"), _round_obs(100.0, 101.0), _config())
    provisional = settle_market(
        _market(market_id="legacy", provisional=True, rule_verified=False),
        _round_obs(100.0, 100.0),
        _config(),
    )
    incomplete = settle_market(
        _market(market_id="inc"),
        [o for o in _round_obs(100.0, 99.0) if o.timestamp < CLOSE - timedelta(seconds=30)],
        _config(),
    )
    summary = summarize_settlement_strata([verified, provisional, incomplete])
    assert summary["verified"]["total"] == 2
    assert summary["verified"]["settled"] == 1
    assert summary["verified"]["verified_outcomes"] == 1
    assert summary["verified"]["incomplete"] == 1
    assert summary["legacy_provisional"]["total"] == 1
    assert summary["legacy_provisional"]["settled"] == 1
    assert summary["legacy_provisional"]["verified_outcomes"] == 0

    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    db = SQLiteStore(paths.sqlite, guard, initialize=True)
    db.record_settlement(verified.to_record())
    row = db.query("SELECT * FROM settlements WHERE settlement_id=?", (verified.settlement_id,))[0]
    assert row["market_id"] == "v"
    assert row["outcome"] == "up"
    assert row["verified"] == 1
    assert row["settlement_model"] == "twap60_final_window"
    assert row["reference_source"] == "chainlink_btc_usd"
    assert row["strike"] == 100.0 and row["reference_value"] == 101.0
    assert json.loads(row["raw_observations_json"])["stratum"] == "verified"
    db.close()