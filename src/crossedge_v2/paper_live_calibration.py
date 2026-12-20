"""Frozen validation calibrator for the paper-live observer.

The artifact is fitted strictly on the September train+validation split
(2026-09-15..2026-09-18), labelled ``validation_2026-09-18``.  The final test
day (2026-09-19) and the sealed holdout are never used.  Artifacts are loaded
only when their configured SHA-256 matches byte-for-byte, so an unhashed or
mismatched file is rejected before any live shadow decision can use it.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from .decisions import CalibrationGate
from .full_analysis import FillCalibration, PlattParams

__all__ = [
    "CALIBRATION_SOURCE",
    "TRAIN_DATES",
    "VALIDATION_DATES",
    "FINAL_TEST_DATES",
    "FrozenCalibrator",
    "load_frozen_calibrator",
    "artifact_sha256",
]

CALIBRATION_SOURCE = "validation_2026-09-18"
TRAIN_DATES = ("2026-09-15", "2026-09-16", "2026-09-17")
VALIDATION_DATES = ("2026-09-18",)
FINAL_TEST_DATES = ("2026-09-19",)
_FITTED_DATES = TRAIN_DATES + VALIDATION_DATES
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_TAIL_MODES = frozenset({"gaussian", "volatility_multiplier", "student_t"})


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _nonneg_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    return value


def artifact_sha256(path: str | Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _date_tuple(value: Any, name: str) -> tuple[str, ...]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ValueError(f"{name} must be a list of date strings")
    return tuple(value)


def _validate_bucket_arrays(payload: Mapping[str, Any], bins: int,
                            label: str) -> tuple[tuple[int, ...], tuple[int, ...]]:
    observations = payload.get("bucket_observations")
    wins = payload.get("bucket_wins")
    if not isinstance(observations, list) or not isinstance(wins, list):
        raise ValueError(f"{label} bucket arrays must be lists")
    if len(observations) != bins or len(wins) != bins:
        raise ValueError(f"{label} bucket arrays must have probability_bins entries")
    obs = tuple(_nonneg_int(item, f"{label}.bucket_observations[]")
                for item in observations)
    win = tuple(_nonneg_int(item, f"{label}.bucket_wins[]") for item in wins)
    for index, (o, w) in enumerate(zip(obs, win)):
        if w > o:
            raise ValueError(f"{label} wins exceed observations in bucket {index}")
    row_count = _nonneg_int(payload.get("row_count"), f"{label}.row_count")
    if row_count != sum(obs):
        raise ValueError(f"{label}.row_count must equal bucket observations")
    if row_count <= 0:
        raise ValueError(f"{label} must contain calibration observations")
    return obs, win


@dataclass(frozen=True)
class FrozenCalibrator:
    calibration_source: str
    artifact_sha256: str
    probability_bins: int
    confidence: float
    min_observations: int
    engine_a_step: str
    engine_a_observations: tuple[int, ...]
    engine_a_wins: tuple[int, ...]
    engine_b_variant: dict[str, Any]
    engine_b_observations: tuple[int, ...]
    engine_b_wins: tuple[int, ...]
    fill_params: PlattParams
    fill_count: int

    def bucket_index(self, probability: float) -> int:
        p = _finite(probability, "probability")
        if p < 0.0 or p > 1.0:
            raise ValueError("probability must be in [0, 1]")
        return min(int(p * self.probability_bins), self.probability_bins - 1)

    def gate_for(self, engine: str, probability: float) -> CalibrationGate:
        if engine == "A":
            observations = self.engine_a_observations
            wins = self.engine_a_wins
        elif engine == "B":
            observations = self.engine_b_observations
            wins = self.engine_b_wins
        else:
            raise ValueError("engine must be 'A' or 'B'")
        index = self.bucket_index(probability)
        return CalibrationGate(
            observations[index], wins[index], self.confidence)

    def calibrate_fill_probability(self, raw_probability: float) -> float:
        calibration = FillCalibration(
            params=self.fill_params, raw_brier=None, calibrated_brier=None,
            count=self.fill_count,
        )
        return calibration.predict(raw_probability)


def load_frozen_calibrator(
    path: str | Path,
    expected_sha256: str | None,
    *,
    expected_source: str = CALIBRATION_SOURCE,
) -> FrozenCalibrator:
    if not isinstance(expected_sha256, str) or not _SHA256_RE.fullmatch(expected_sha256):
        raise ValueError(
            "frozen calibration requires a lowercase 64-hex SHA-256 pin")
    if expected_source != CALIBRATION_SOURCE:
        raise ValueError(
            f"calibration source must be {CALIBRATION_SOURCE!r}")
    artifact_path = Path(path)
    if not artifact_path.is_file():
        raise ValueError(f"calibration artifact not found: {artifact_path}")
    raw_bytes = artifact_path.read_bytes()
    actual_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    if actual_sha256 != expected_sha256:
        raise ValueError(
            f"calibration artifact SHA-256 mismatch: expected "
            f"{expected_sha256}, got {actual_sha256}")
    try:
        payload = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("calibration artifact is not valid UTF-8 JSON") from exc
    if not isinstance(payload, dict):
        raise ValueError("calibration artifact must be a JSON object")
    schema = payload.get("schema_version")
    if isinstance(schema, bool) or schema != 1:
        raise ValueError("unsupported calibration artifact schema_version")
    source = payload.get("calibration_source")
    if source != CALIBRATION_SOURCE:
        raise ValueError(
            f"calibration_source must be {CALIBRATION_SOURCE!r}, got {source!r}")
    if _date_tuple(payload.get("fitted_dates"), "fitted_dates") != _FITTED_DATES:
        raise ValueError(
            "fitted_dates must be exactly the September train+validation split")
    if _date_tuple(payload.get("train_dates"), "train_dates") != TRAIN_DATES:
        raise ValueError("train_dates must be 2026-09-15..2026-09-17")
    if _date_tuple(payload.get("validation_dates"), "validation_dates") \
            != VALIDATION_DATES:
        raise ValueError("validation_dates must be 2026-09-18")
    excluded = _date_tuple(
        payload.get("excluded_final_test_dates"), "excluded_final_test_dates")
    if "2026-09-19" not in excluded:
        raise ValueError("artifact must record exclusion of 2026-09-19")
    if payload.get("holdout_used") is not False:
        raise ValueError("artifact must declare holdout_used=false")
    fitted = set(_FITTED_DATES)
    all_listed = set(_date_tuple(payload.get("fitted_dates"), "fitted_dates"))
    if any(date >= "2026-11-01" and date <= "2026-11-27" for date in all_listed):
        raise ValueError("artifact references the sealed holdout")
    if fitted != set(_FITTED_DATES):
        raise ValueError("artifact fitted dates are invalid")

    bins = payload.get("probability_bins")
    if isinstance(bins, bool) or not isinstance(bins, int) or bins < 2:
        raise ValueError("probability_bins must be an integer >= 2")
    confidence = _finite(payload.get("confidence"), "confidence")
    if confidence != 0.95:
        raise ValueError("calibration artifact confidence must be 0.95")
    min_observations = payload.get("min_observations")
    if isinstance(min_observations, bool) or not isinstance(min_observations, int) \
            or min_observations < 1:
        raise ValueError("min_observations must be a positive integer")

    engine_a = payload.get("engine_a")
    if not isinstance(engine_a, dict):
        raise ValueError("engine_a must be an object")
    step = engine_a.get("ladder_step")
    if step not in ("A0", "A1"):
        raise ValueError("engine_a ladder_step must be A0 or A1 for live shadow")
    a_obs, a_wins = _validate_bucket_arrays(engine_a, bins, "engine_a")

    engine_b = payload.get("engine_b")
    if not isinstance(engine_b, dict):
        raise ValueError("engine_b must be an object")
    variant = engine_b.get("variant")
    if not isinstance(variant, dict):
        raise ValueError("engine_b.variant must be an object")
    tail_mode = variant.get("tail_mode")
    if tail_mode not in _TAIL_MODES:
        raise ValueError("engine_b variant has unknown tail_mode")
    multiplier = _finite(variant.get("multiplier"), "engine_b.multiplier")
    df = _finite(variant.get("df"), "engine_b.df")
    if multiplier <= 0.0 or df <= 0.0:
        raise ValueError("engine_b multiplier and df must be positive")
    b_obs, b_wins = _validate_bucket_arrays(engine_b, bins, "engine_b")

    fill = payload.get("fill_probability")
    if not isinstance(fill, dict):
        raise ValueError("fill_probability must be an object")
    slope = _finite(fill.get("slope"), "fill_probability.slope")
    intercept = _finite(fill.get("intercept"), "fill_probability.intercept")
    fill_count = fill.get("count")
    if isinstance(fill_count, bool) or not isinstance(fill_count, int) \
            or fill_count < 1:
        raise ValueError("fill_probability.count must be a positive integer")

    return FrozenCalibrator(
        calibration_source=source,
        artifact_sha256=actual_sha256,
        probability_bins=bins,
        confidence=confidence,
        min_observations=min_observations,
        engine_a_step=step,
        engine_a_observations=a_obs,
        engine_a_wins=a_wins,
        engine_b_variant={
            "tail_mode": tail_mode,
            "multiplier": multiplier,
            "df": df,
        },
        engine_b_observations=b_obs,
        engine_b_wins=b_wins,
        fill_params=PlattParams(slope=slope, intercept=intercept),
        fill_count=fill_count,
    )
