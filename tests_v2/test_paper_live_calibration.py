from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path

import pytest

from crossedge_v2.decisions import wilson_lower_bound
from crossedge_v2.full_analysis import PlattParams, apply_platt
from crossedge_v2.paper_live import (
    PaperLiveConfig,
    PaperLiveEndpoints,
    load_paper_live_config,
)
from crossedge_v2.paper_live_calibration import (
    CALIBRATION_SOURCE,
    load_frozen_calibrator,
)


def _payload(**overrides):
    payload = {
        "schema_version": 1,
        "calibration_source": CALIBRATION_SOURCE,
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
            "bucket_observations": [10, 20, 100, 0, 0],
            "bucket_wins": [8, 12, 80, 0, 0],
            "row_count": 130,
        },
        "engine_b": {
            "variant": {
                "tail_mode": "volatility_multiplier",
                "multiplier": 1.5,
                "df": 6.0,
            },
            "bucket_observations": [50, 0, 100, 0, 10],
            "bucket_wins": [45, 0, 70, 0, 8],
            "row_count": 160,
        },
        "fill_probability": {
            "intercept": -1.0,
            "slope": 2.0,
            "count": 536,
        },
    }
    payload.update(overrides)
    return payload


def _write_artifact(path: Path, payload: dict) -> str:
    path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_frozen_calibrator_gate_buckets_fill_platt_and_selected_models(tmp_path):
    path = tmp_path / "validation_2026-09-18.json"
    digest = _write_artifact(path, _payload())

    calibrator = load_frozen_calibrator(path, digest)

    assert calibrator.calibration_source == "validation_2026-09-18"
    assert calibrator.artifact_sha256 == digest
    assert calibrator.probability_bins == 5
    assert calibrator.confidence == 0.95
    assert calibrator.engine_a_step == "A0"
    assert calibrator.engine_b_variant == {
        "tail_mode": "volatility_multiplier", "multiplier": 1.5, "df": 6.0,
    }

    # int(0.45 * 5) == 2 -> the 100-observation / 80-win bucket.
    gate = calibrator.gate_for("A", 0.45)
    assert gate.observations == 100
    assert gate.wins == 80
    assert gate.confidence == 0.95
    assert gate.lower_bound() == pytest.approx(
        wilson_lower_bound(80, 100, 0.95))

    # The top probability edge uses the final bucket, including p == 1.0.
    top = calibrator.gate_for("B", 1.0)
    assert top.observations == 10 and top.wins == 8
    assert calibrator.bucket_index(0.999999) == 4

    # Fill calibration is sigmoid(2 * logit(0.5) - 1) = sigmoid(-1).
    expected = 1.0 / (1.0 + math.exp(1.0))
    assert calibrator.calibrate_fill_probability(0.5) == pytest.approx(expected)
    direct = apply_platt(PlattParams(slope=2.0, intercept=-1.0), 0.0)
    assert direct == pytest.approx(expected)

    with pytest.raises(ValueError):
        calibrator.gate_for("C", 0.5)
    with pytest.raises(ValueError):
        calibrator.gate_for("A", 1.1)


def test_frozen_calibrator_rejects_unhashed_mismatched_and_leaky_artifacts(tmp_path):
    path = tmp_path / "validation_2026-09-18.json"
    digest = _write_artifact(path, _payload())

    for bad_hash in (None, "", "abc", "0" * 64, digest.upper()):
        with pytest.raises(ValueError):
            load_frozen_calibrator(path, bad_hash)
    load_frozen_calibrator(path, digest)
    with pytest.raises(ValueError):
        load_frozen_calibrator(tmp_path / "missing.json", digest)

    leaky_cases = [
        {"calibration_source": "test_2026-09-19"},
        {"fitted_dates": [
            "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-19"]},
        {"validation_dates": ["2026-09-19"]},
        {"fitted_dates": [
            "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18",
            "2026-11-02"]},
        {"holdout_used": True},
        {"confidence": 0.90},
        {"probability_bins": 5, "engine_a": {"ladder_step": "A4"}},
    ]
    for overrides in leaky_cases:
        payload = _payload()
        for key, value in overrides.items():
            if key == "engine_a":
                payload["engine_a"] = {**payload["engine_a"], **value}
            else:
                payload[key] = value
        bad_path = tmp_path / "bad.json"
        bad_digest = _write_artifact(bad_path, payload)
        with pytest.raises(ValueError):
            load_frozen_calibrator(bad_path, bad_digest)


def test_paper_live_config_calibration_modes_and_keepalive_validation(tmp_path):
    artifact_path = tmp_path / "artifact.json"
    digest = _write_artifact(artifact_path, _payload())
    base = {
        "schema_version": 1,
        "config_version": "test-config",
        "mode": "paper_live_observation",
        "recorder_pid_file": str(tmp_path / "recorder.pid"),
        "sqlite_path": str(tmp_path / "paper_live.sqlite"),
        "parquet_root": str(tmp_path / "parquet"),
        "status_jsonl": str(tmp_path / "status.jsonl"),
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
            "polymarket_clob_ws": "wss://example.invalid/clob",
            "binance_ws": "wss://example.invalid/binance",
            "coinbase_ws": "wss://example.invalid/coinbase",
        },
    }

    def load(**overrides):
        path = tmp_path / "paper_live.json"
        path.write_text(json.dumps({**base, **overrides}), encoding="utf-8")
        return load_paper_live_config(path)

    warm = load(calibration_mode="live_warmup")
    assert warm.calibration_mode == "live_warmup"
    assert warm.calibrator_path is None
    assert warm.clob_ping_interval_seconds == pytest.approx(20.0)
    assert warm.clob_ping_timeout_seconds == pytest.approx(20.0)

    frozen = load(
        calibration_mode="frozen_validation",
        calibrator_path=str(artifact_path),
        calibrator_sha256=digest,
        calibration_source="validation_2026-09-18",
        clob_ping_interval_seconds=12.5,
        clob_ping_timeout_seconds=7.5,
    )
    assert frozen.calibration_mode == "frozen_validation"
    assert frozen.calibration_source == "validation_2026-09-18"
    assert frozen.clob_ping_interval_seconds == pytest.approx(12.5)
    assert frozen.clob_ping_timeout_seconds == pytest.approx(7.5)

    bad_overrides = [
        {"calibration_mode": "magic"},
        {"calibration_mode": "frozen_validation"},
        {"calibration_mode": "frozen_validation", "calibrator_path": str(artifact_path)},
        {"calibration_mode": "frozen_validation", "calibrator_path": str(artifact_path),
         "calibrator_sha256": "abc", "calibration_source": "validation_2026-09-18"},
        {"calibration_mode": "frozen_validation", "calibrator_path": str(artifact_path),
         "calibrator_sha256": digest, "calibration_source": "2026-09-19"},
        {"calibrator_path": str(artifact_path), "calibrator_sha256": digest},
        {"clob_ping_interval_seconds": 0.0},
        {"clob_ping_timeout_seconds": -1.0},
        {"clob_ping_interval_seconds": float("nan")},
    ]
    for overrides in bad_overrides:
        with pytest.raises(ValueError):
            load(**overrides)

    # Direct dataclass construction also enforces the same invariants.
    with pytest.raises(ValueError):
        PaperLiveConfig(
            config_version="x", recorder_pid_file="p", sqlite_path="s",
            parquet_root="q", status_jsonl="j", discovery_interval_seconds=1.0,
            decision_interval_seconds=1.0, latency_ms=0.0,
            queue_model="conservative", queue_fraction=1.0,
            cancellation_uncertainty_shares=0.0, maker_margin=0.0,
            min_edge=0.0, max_spread=0.1, min_top_depth=0.0,
            max_feed_age_seconds=1.0, markout_horizons_seconds=(1,),
            proxy_window_seconds=60.0, strike_agreement_tolerance=0.01,
            status_refresh_seconds=1.0, max_runtime_seconds=60.0,
            endpoints=PaperLiveEndpoints(
                gamma_events_url="https://example.invalid/events",
                polymarket_clob_ws="wss://example.invalid/clob",
                binance_ws="wss://example.invalid/binance",
                coinbase_ws="wss://example.invalid/coinbase",
            ),
            calibration_mode="frozen_validation",
        )
