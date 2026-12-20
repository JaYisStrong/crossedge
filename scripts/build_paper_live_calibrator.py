#!/usr/bin/env python3
"""Build the hashed frozen validation calibrator for the paper-live runner.

Only the September train+validation dates (2026-09-15..2026-09-18) are read.
The final test day (2026-09-19) and the sealed holdout are never loaded.
The output is deterministic so its SHA-256 can be pinned in
``config/v2/paper_live.json``.

Usage:
    PYTHONPATH=src .venv/bin/python scripts/build_paper_live_calibrator.py
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any, Sequence

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from crossedge_v2.broker import load_broker_config  # noqa: E402
from crossedge_v2.full_analysis import (  # noqa: E402
    calibrate_fill_probability,
    maker_fill_calibration_rows,
)
from crossedge_v2.full_report import (  # noqa: E402
    _b_pairs,
    _pairs,
    _select_b,
    _select_step,
    _train_models,
    load_full_days,
)
from crossedge_v2.full_training import FullReplayConfig  # noqa: E402
from crossedge_v2.paper_live_calibration import (  # noqa: E402
    CALIBRATION_SOURCE,
    FINAL_TEST_DATES,
    TRAIN_DATES,
    VALIDATION_DATES,
)

DEFAULT_OUTPUT = "config/v2/calibration/validation_2026-09-18.json"
_PROBABILITY_BINS = 5
_CONFIDENCE = 0.95
_MIN_OBSERVATIONS = 100


def _bucket_counts(
    rows: Sequence[tuple[float, int]], bins: int,
) -> tuple[list[int], list[int]]:
    observations = [0] * bins
    wins = [0] * bins
    for probability, outcome in rows:
        if not 0.0 <= probability <= 1.0:
            raise ValueError("probability outside [0, 1]")
        if outcome not in (0, 1):
            raise ValueError("outcome must be 0 or 1")
        index = min(int(probability * bins), bins - 1)
        observations[index] += 1
        wins[index] += outcome
    return observations, wins


def build_artifact(repo_root: str | Path) -> tuple[dict[str, Any], dict[str, Any]]:
    repo = Path(repo_root).resolve()
    fitted_dates = TRAIN_DATES + VALIDATION_DATES
    replay = FullReplayConfig(dates=fitted_dates)
    days = load_full_days(repo, replay)
    train_records = [
        record for date in TRAIN_DATES for record in days[date].records
    ]
    validation_records = [
        record for date in VALIDATION_DATES for record in days[date].records
    ]
    if not train_records or not validation_records:
        raise ValueError("train and validation records must be non-empty")

    models = _train_models(train_records)
    engine_a = _select_step(
        train_records, validation_records, models, _PROBABILITY_BINS)
    engine_b = _select_b(
        train_records, validation_records, _PROBABILITY_BINS)
    a_step = engine_a["selected"]
    b_name = engine_b["selected"]
    b_variant = engine_b["variants"][b_name]

    a_rows = _pairs(train_records, a_step, models) \
        + _pairs(validation_records, a_step, models)
    b_rows = _b_pairs(train_records, b_variant) \
        + _b_pairs(validation_records, b_variant)
    a_obs, a_wins = _bucket_counts(a_rows, _PROBABILITY_BINS)
    b_obs, b_wins = _bucket_counts(b_rows, _PROBABILITY_BINS)

    broker = load_broker_config(repo / "config" / "v2" / "broker.json")
    fill_rows = []
    for date in fitted_dates:
        fill_rows.extend(
            maker_fill_calibration_rows(days[date].records, broker))
    fill_fit = calibrate_fill_probability(fill_rows)
    if fill_fit.params is None:
        raise ValueError("fill calibration produced no Platt parameters")

    payload: dict[str, Any] = {
        "schema_version": 1,
        "calibration_source": CALIBRATION_SOURCE,
        "fitted_dates": list(fitted_dates),
        "train_dates": list(TRAIN_DATES),
        "validation_dates": list(VALIDATION_DATES),
        "excluded_final_test_dates": list(FINAL_TEST_DATES),
        "holdout_used": False,
        "probability_bins": _PROBABILITY_BINS,
        "confidence": _CONFIDENCE,
        "min_observations": _MIN_OBSERVATIONS,
        "engine_a": {
            "ladder_step": a_step,
            "bucket_observations": a_obs,
            "bucket_wins": a_wins,
            "row_count": len(a_rows),
        },
        "engine_b": {
            "selected_variant": b_name,
            "variant": {
                "tail_mode": b_variant["tail_mode"],
                "multiplier": b_variant["multiplier"],
                "df": b_variant["df"],
            },
            "bucket_observations": b_obs,
            "bucket_wins": b_wins,
            "row_count": len(b_rows),
        },
        "fill_probability": {
            "intercept": fill_fit.params.intercept,
            "slope": fill_fit.params.slope,
            "count": fill_fit.count,
            "raw_brier": fill_fit.raw_brier,
            "calibrated_brier": fill_fit.calibrated_brier,
        },
    }
    summary = {
        "calibration_source": CALIBRATION_SOURCE,
        "fitted_dates": list(fitted_dates),
        "engine_a": a_step,
        "engine_b": b_name,
        "engine_a_rows": len(a_rows),
        "engine_b_rows": len(b_rows),
        "fill_count": fill_fit.count,
        "fill_intercept": fill_fit.params.intercept,
        "fill_slope": fill_fit.params.slope,
    }
    return payload, summary


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build the frozen September validation calibrator")
    parser.add_argument("--base-dir", default=str(ROOT))
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    args = parser.parse_args(argv)
    base = Path(args.base_dir).resolve()
    payload, summary = build_artifact(base)
    output = Path(args.output)
    if not output.is_absolute():
        output = base / output
    output.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    output.write_text(raw, encoding="utf-8")
    summary["output"] = str(output)
    summary["sha256"] = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
