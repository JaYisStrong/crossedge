"""Shared paper-only settlement reconstruction engine (Phase 2, D4).

Reconstructs the opening 60-second Chainlink TWAP reference ``K`` and the
closing reference ``W_T`` from historical reference observations only.  Never
substitutes Binance/Coinbase/other spot feeds for Chainlink settlement data:
missing, partial, duplicate-conflicting, or non-reference data fails closed as
``settlement_data_incomplete`` or ``invalid`` and never fabricates an outcome.

Legacy markets approved by D4 are settled under the frozen provisional
60-second Chainlink TWAP start rule and equality-Up convention, retained for
training with ``provisional_start_ref=True``, and always reported in their own
``legacy_provisional`` stratum.  They are never counted as verified outcomes.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

from .timeutil import format_utc, parse_utc

__all__ = [
    "CHAINLINK_SOURCES",
    "SETTLEMENT_MODELS",
    "SettlementConfig",
    "ReferenceObservation",
    "SettlementMarket",
    "SettlementResult",
    "load_settlement_config",
    "settle_market",
    "summarize_settlement_strata",
]

CHAINLINK_SOURCES = frozenset({
    "chainlink_btc_usd", "chainlink_twap60", "chainlink_twap30",
})
SETTLEMENT_MODELS = frozenset({"twap60_final_window", "spot_at_close"})
_ALLOWED_CONFIG_KEYS = frozenset({
    "schema_version", "config_version", "model", "reference_source",
    "window_seconds", "max_gap_seconds", "boundary_tolerance_seconds",
    "equality_resolves_up", "admit_provisional_legacy", "model_verified",
    "reference_source_verified",
})
_REQUIRED_CONFIG_KEYS = frozenset({
    "schema_version", "config_version", "model", "reference_source",
    "window_seconds", "max_gap_seconds", "boundary_tolerance_seconds",
    "equality_resolves_up", "admit_provisional_legacy",
})


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _boolean(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be boolean")
    return value


def _aware(dt: Any, name: str) -> datetime:
    if not isinstance(dt, datetime):
        raise ValueError(f"{name} must be a timezone-aware datetime")
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware UTC")
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True)
class SettlementConfig:
    model: str = "twap60_final_window"
    reference_source: str = "chainlink_btc_usd"
    window_seconds: float = 60.0
    max_gap_seconds: float = 2.0
    boundary_tolerance_seconds: float = 1.0
    equality_resolves_up: bool = True
    admit_provisional_legacy: bool = True
    model_verified: bool = True
    reference_source_verified: bool = True
    schema_version: int = 1
    config_version: str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.schema_version, bool) or self.schema_version != 1:
            raise ValueError("unsupported settlement config schema_version")
        if not isinstance(self.model, str) or self.model not in SETTLEMENT_MODELS:
            raise ValueError(f"unknown settlement model: {self.model!r}")
        if not isinstance(self.reference_source, str) \
                or self.reference_source not in CHAINLINK_SOURCES:
            raise ValueError("settlement reference_source must be a Chainlink channel")
        window = _finite(self.window_seconds, "window_seconds")
        if window <= 0.0:
            raise ValueError("window_seconds must be positive")
        if self.model == "twap60_final_window" and window != 60.0:
            raise ValueError("twap60_final_window requires window_seconds == 60")
        if _finite(self.max_gap_seconds, "max_gap_seconds") <= 0.0:
            raise ValueError("max_gap_seconds must be positive")
        _finite(self.boundary_tolerance_seconds, "boundary_tolerance_seconds")
        if _finite(self.boundary_tolerance_seconds, "boundary_tolerance_seconds") < 0.0:
            raise ValueError("boundary_tolerance_seconds must be non-negative")
        for name in (
            "equality_resolves_up", "admit_provisional_legacy",
            "model_verified", "reference_source_verified",
        ):
            _boolean(getattr(self, name), name)
        if self.config_version is not None and (
            not isinstance(self.config_version, str) or not self.config_version.strip()
        ):
            raise ValueError("config_version must be a nonempty string")


def load_settlement_config(path: str | Path) -> SettlementConfig:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("settlement config must be a JSON object")
    unknown = set(raw) - _ALLOWED_CONFIG_KEYS
    if unknown:
        raise ValueError(f"unknown settlement config keys: {sorted(unknown)}")
    missing = _REQUIRED_CONFIG_KEYS - set(raw)
    if missing:
        raise ValueError(f"missing settlement config keys: {sorted(missing)}")
    return SettlementConfig(**raw)


@dataclass(frozen=True)
class ReferenceObservation:
    source: str
    timestamp: datetime
    value: float
    received_timestamp: datetime | None = None


@dataclass(frozen=True)
class SettlementMarket:
    market_id: str
    window_start: datetime
    close_timestamp: datetime
    settlement_model: str
    equality_resolves_up: bool | None = None
    rule_verified: bool = True
    provisional_start_ref: bool = False
    twap_lookback_seconds: float | None = 60.0

    def __post_init__(self) -> None:
        if not isinstance(self.market_id, str) or not self.market_id.strip():
            raise ValueError("market_id must be nonempty")
        start = _aware(self.window_start, "window_start")
        close = _aware(self.close_timestamp, "close_timestamp")
        if close <= start:
            raise ValueError("close_timestamp must follow window_start")
        if not isinstance(self.settlement_model, str) or not self.settlement_model:
            raise ValueError("settlement_model must be nonempty")
        if self.equality_resolves_up is not None:
            _boolean(self.equality_resolves_up, "equality_resolves_up")
        _boolean(self.rule_verified, "rule_verified")
        _boolean(self.provisional_start_ref, "provisional_start_ref")
        if self.twap_lookback_seconds is not None:
            _finite(self.twap_lookback_seconds, "twap_lookback_seconds")


@dataclass(frozen=True)
class SettlementResult:
    settlement_id: str
    market_id: str
    window_start: datetime
    close_timestamp: datetime
    settlement_model: str
    reference_source: str
    status: str
    outcome: str | None
    outcome_value: int | None
    strike: float | None
    reference_value: float | None
    verified: bool
    provisional_start_ref: bool
    stratum: str
    data_quality_status: str
    training_eligible: bool
    reasons: tuple[str, ...]
    duplicate_timestamp_count: int
    out_of_order_observations: bool
    ignored_non_reference_observations: int
    opening_observation_count: int
    closing_observation_count: int
    opening_first_timestamp: datetime | None
    opening_last_timestamp: datetime | None
    closing_first_timestamp: datetime | None
    closing_last_timestamp: datetime | None
    opening_max_gap_seconds: float | None
    closing_max_gap_seconds: float | None
    opening_observations: tuple[tuple[datetime, float], ...]
    closing_observations: tuple[tuple[datetime, float], ...]

    def to_record(self, *, created_at: Any = None) -> dict[str, Any]:
        created = format_utc(self.close_timestamp if created_at is None
                             else parse_utc(created_at, field="created_at"))
        raw = {
            "stratum": self.stratum,
            "provisional_start_ref": self.provisional_start_ref,
            "training_eligible": self.training_eligible,
            "reasons": list(self.reasons),
            "duplicate_timestamp_count": self.duplicate_timestamp_count,
            "out_of_order_observations": self.out_of_order_observations,
            "ignored_non_reference_observations": self.ignored_non_reference_observations,
            "opening_observation_count": self.opening_observation_count,
            "closing_observation_count": self.closing_observation_count,
            "opening_observations": [
                [format_utc(ts), value] for ts, value in self.opening_observations
            ],
            "closing_observations": [
                [format_utc(ts), value] for ts, value in self.closing_observations
            ],
        }
        return {
            "settlement_id": self.settlement_id,
            "market_id": self.market_id,
            "settlement_timestamp": format_utc(self.close_timestamp),
            "settlement_model": self.settlement_model,
            "reference_source": self.reference_source,
            "strike": self.strike,
            "reference_value": self.reference_value,
            "outcome": self.outcome,
            "verified": int(self.verified),
            "data_quality_status": self.data_quality_status,
            "raw_observations_json": json.dumps(raw, separators=(",", ":"), sort_keys=True),
            "created_at": created,
        }


@dataclass(frozen=True)
class _WindowReconstruction:
    complete: bool
    value: float | None
    observations: tuple[tuple[datetime, float], ...]
    first_timestamp: datetime | None
    last_timestamp: datetime | None
    max_gap_seconds: float | None
    reasons: tuple[str, ...]

    @property
    def count(self) -> int:
        return len(self.observations)


def _stratum(market: SettlementMarket) -> str:
    if market.provisional_start_ref:
        return "legacy_provisional"
    return "verified" if market.rule_verified else "unverified"


def _settlement_id(market: SettlementMarket, config: SettlementConfig) -> str:
    text = "|".join((
        market.market_id, format_utc(market.window_start),
        format_utc(market.close_timestamp), config.model,
        config.reference_source,
    ))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _invalid_result(
    *, market: SettlementMarket, config: SettlementConfig,
    settlement_id: str, stratum: str, reasons: tuple[str, ...],
    duplicate_count: int = 0, out_of_order: bool = False,
    ignored: int = 0,
) -> SettlementResult:
    return SettlementResult(
        settlement_id=settlement_id,
        market_id=market.market_id,
        window_start=market.window_start.astimezone(timezone.utc),
        close_timestamp=market.close_timestamp.astimezone(timezone.utc),
        settlement_model=market.settlement_model,
        reference_source=config.reference_source,
        status="invalid",
        outcome=None,
        outcome_value=None,
        strike=None,
        reference_value=None,
        verified=False,
        provisional_start_ref=market.provisional_start_ref,
        stratum=stratum,
        data_quality_status="invalid",
        training_eligible=False,
        reasons=tuple(dict.fromkeys(reasons)),
        duplicate_timestamp_count=duplicate_count,
        out_of_order_observations=out_of_order,
        ignored_non_reference_observations=ignored,
        opening_observation_count=0,
        closing_observation_count=0,
        opening_first_timestamp=None,
        opening_last_timestamp=None,
        closing_first_timestamp=None,
        closing_last_timestamp=None,
        opening_max_gap_seconds=None,
        closing_max_gap_seconds=None,
        opening_observations=(),
        closing_observations=(),
    )


def _reconstruct_twap_window(
    sorted_observations: list[tuple[datetime, float]],
    window_start: datetime,
    window_end: datetime,
    config: SettlementConfig,
) -> _WindowReconstruction:
    relevant = tuple(
        (ts, value) for ts, value in sorted_observations
        if window_start <= ts < window_end
    )
    if not relevant:
        return _WindowReconstruction(
            False, None, (), None, None, None, ("no_observations",)
        )
    first = relevant[0][0]
    last = relevant[-1][0]
    gaps = [
        (relevant[i][0] - relevant[i - 1][0]).total_seconds()
        for i in range(1, len(relevant))
    ]
    max_gap = max(gaps) if gaps else None
    reasons: list[str] = []
    tolerance = config.boundary_tolerance_seconds
    if (first - window_start).total_seconds() > tolerance + 1e-9:
        reasons.append("late_first_observation")
    if (window_end - last).total_seconds() > tolerance + 1e-9:
        reasons.append("early_last_observation")
    if max_gap is not None and max_gap > config.max_gap_seconds + 1e-9:
        reasons.append("gap_exceeds_limit")
    complete = not reasons
    value = (sum(v for _, v in relevant) / len(relevant)) if complete else None
    return _WindowReconstruction(
        complete, value, relevant, first, last, max_gap, tuple(reasons)
    )


def _reconstruct_spot(
    sorted_observations: list[tuple[datetime, float]],
    target: datetime,
    config: SettlementConfig,
    *,
    allow_after: bool,
) -> _WindowReconstruction:
    tolerance = config.boundary_tolerance_seconds
    candidates: list[tuple[float, datetime, float]] = []
    for ts, value in sorted_observations:
        delta = (ts - target).total_seconds()
        if allow_after:
            matches = abs(delta) <= tolerance + 1e-9
        else:
            matches = -tolerance - 1e-9 <= delta <= 1e-9
        if matches:
            candidates.append((abs(delta), ts, value))
    if not candidates:
        return _WindowReconstruction(
            False, None, (), None, None, None, ("no_observations",)
        )
    candidates.sort(key=lambda item: (item[0], item[1]))
    best_distance, best_ts, best_value = candidates[0]
    tied = [
        item for item in candidates
        if abs(item[0] - best_distance) <= 1e-9 and item[1] != best_ts
    ]
    if any(item[2] != best_value for item in tied):
        return _WindowReconstruction(
            False, None, tuple((ts, val) for _, ts, val in candidates),
            candidates[0][1], candidates[-1][1], None,
            ("ambiguous_spot_reference",),
        )
    observation = ((best_ts, best_value),)
    return _WindowReconstruction(
        True, best_value, observation, best_ts, best_ts, None, ()
    )


def _validate_reference_observation(
    observation: Any, config: SettlementConfig
) -> tuple[datetime, float] | None:
    if not isinstance(observation, ReferenceObservation):
        raise ValueError("observations must be ReferenceObservation instances")
    if not isinstance(observation.source, str) or not observation.source:
        raise ValueError("observation source must be a nonempty string")
    if observation.source != config.reference_source:
        return None
    ts = _aware(observation.timestamp, "observation timestamp")
    value = _finite(observation.value, "observation value")
    if value <= 0.0:
        raise ValueError("observation value must be positive")
    if observation.received_timestamp is not None:
        _aware(observation.received_timestamp, "observation received_timestamp")
    return ts, value


def settle_market(
    market: SettlementMarket,
    observations: Iterable[ReferenceObservation],
    config: SettlementConfig,
) -> SettlementResult:
    """Reconstruct a 5-minute market's verified/provisional settlement outcome."""
    if not isinstance(market, SettlementMarket):
        raise ValueError("market must be a SettlementMarket")
    if not isinstance(config, SettlementConfig):
        raise ValueError("config must be a SettlementConfig")
    if isinstance(observations, (str, bytes, dict)):
        raise ValueError("observations must be an iterable of ReferenceObservation")

    stratum = _stratum(market)
    settlement_id = _settlement_id(market, config)
    preconditions: list[str] = []
    if not market.rule_verified and not market.provisional_start_ref:
        preconditions.append("rule_unverified")
    if market.provisional_start_ref and not config.admit_provisional_legacy:
        preconditions.append("provisional_not_admitted")
    if market.settlement_model != config.model:
        preconditions.append("settlement_model_mismatch")
    if config.model == "twap60_final_window":
        lookback = market.twap_lookback_seconds
        if lookback is None or float(lookback) != 60.0:
            preconditions.append("twap_lookback_mismatch")
    if not config.model_verified or not config.reference_source_verified:
        preconditions.append("settlement_config_unverified")
    if preconditions:
        return _invalid_result(
            market=market, config=config, settlement_id=settlement_id,
            stratum=stratum, reasons=tuple(preconditions),
        )

    start = _aware(market.window_start, "window_start")
    close = _aware(market.close_timestamp, "close_timestamp")
    relevant: list[tuple[datetime, float]] = []
    ignored = 0
    out_of_order = False
    previous_input: datetime | None = None
    tolerance = config.boundary_tolerance_seconds

    for item in observations:
        validated = _validate_reference_observation(item, config)
        if validated is None:
            ignored += 1
            continue
        ts, value = validated
        if config.model == "twap60_final_window":
            in_window = (
                start - timedelta(seconds=60) <= ts < start
                or close - timedelta(seconds=60) <= ts < close
            )
        else:
            in_window = (
                abs((ts - start).total_seconds()) <= tolerance + 1e-9
                or -tolerance - 1e-9 <= (ts - close).total_seconds() <= 1e-9
            )
        if not in_window:
            continue
        if previous_input is not None and ts < previous_input:
            out_of_order = True
        previous_input = ts
        relevant.append((ts, value))

    deduped: dict[datetime, float] = {}
    duplicate_count = 0
    conflict = False
    for ts, value in relevant:
        if ts in deduped:
            if deduped[ts] == value:
                duplicate_count += 1
            else:
                conflict = True
        else:
            deduped[ts] = value
    if conflict:
        return _invalid_result(
            market=market, config=config, settlement_id=settlement_id,
            stratum=stratum, reasons=("conflicting_duplicate_timestamps",),
            duplicate_count=duplicate_count, out_of_order=out_of_order,
            ignored=ignored,
        )

    sorted_obs = sorted(deduped.items(), key=lambda pair: pair[0])
    if config.model == "twap60_final_window":
        opening = _reconstruct_twap_window(
            sorted_obs, start - timedelta(seconds=60), start, config
        )
        closing = _reconstruct_twap_window(
            sorted_obs, close - timedelta(seconds=60), close, config
        )
    else:
        opening = _reconstruct_spot(sorted_obs, start, config, allow_after=True)
        closing = _reconstruct_spot(sorted_obs, close, config, allow_after=False)

    outcome_reasons: list[str] = []
    if not opening.complete:
        outcome_reasons.append("strike_window_incomplete")
    if not closing.complete:
        outcome_reasons.append("closing_window_incomplete")
    if not relevant and ignored > 0:
        outcome_reasons.append("no_reference_observations_for_windows")

    strike = opening.value if opening.complete else None
    reference_value = closing.value if closing.complete else None
    if outcome_reasons:
        status = "settlement_data_incomplete"
        return SettlementResult(
            settlement_id=settlement_id,
            market_id=market.market_id,
            window_start=start,
            close_timestamp=close,
            settlement_model=market.settlement_model,
            reference_source=config.reference_source,
            status=status,
            outcome=None,
            outcome_value=None,
            strike=strike,
            reference_value=reference_value,
            verified=False,
            provisional_start_ref=market.provisional_start_ref,
            stratum=stratum,
            data_quality_status=status,
            training_eligible=False,
            reasons=tuple(outcome_reasons),
            duplicate_timestamp_count=duplicate_count,
            out_of_order_observations=out_of_order,
            ignored_non_reference_observations=ignored,
            opening_observation_count=opening.count,
            closing_observation_count=closing.count,
            opening_first_timestamp=opening.first_timestamp,
            opening_last_timestamp=opening.last_timestamp,
            closing_first_timestamp=closing.first_timestamp,
            closing_last_timestamp=closing.last_timestamp,
            opening_max_gap_seconds=opening.max_gap_seconds,
            closing_max_gap_seconds=closing.max_gap_seconds,
            opening_observations=opening.observations,
            closing_observations=closing.observations,
        )

    assert strike is not None and reference_value is not None
    equality_up = config.equality_resolves_up if market.equality_resolves_up is None \
        else market.equality_resolves_up
    is_up = (reference_value >= strike) if equality_up else (reference_value > strike)
    outcome = "up" if is_up else "down"
    provisional = market.provisional_start_ref
    verified = bool(
        not provisional and market.rule_verified
        and config.model_verified and config.reference_source_verified
    )
    return SettlementResult(
        settlement_id=settlement_id,
        market_id=market.market_id,
        window_start=start,
        close_timestamp=close,
        settlement_model=market.settlement_model,
        reference_source=config.reference_source,
        status="settled",
        outcome=outcome,
        outcome_value=1 if is_up else 0,
        strike=strike,
        reference_value=reference_value,
        verified=verified,
        provisional_start_ref=provisional,
        stratum=stratum,
        data_quality_status="provisional" if provisional else (
            "ok" if verified else "unverified"
        ),
        training_eligible=bool(verified or provisional),
        reasons=(),
        duplicate_timestamp_count=duplicate_count,
        out_of_order_observations=out_of_order,
        ignored_non_reference_observations=ignored,
        opening_observation_count=opening.count,
        closing_observation_count=closing.count,
        opening_first_timestamp=opening.first_timestamp,
        opening_last_timestamp=opening.last_timestamp,
        closing_first_timestamp=closing.first_timestamp,
        closing_last_timestamp=closing.last_timestamp,
        opening_max_gap_seconds=opening.max_gap_seconds,
        closing_max_gap_seconds=closing.max_gap_seconds,
        opening_observations=opening.observations,
        closing_observations=closing.observations,
    )


def summarize_settlement_strata(
    results: Iterable[SettlementResult],
) -> dict[str, dict[str, int]]:
    """Descriptive settlement counts by stratum; verified and legacy never pool."""
    summary: dict[str, dict[str, int]] = {}
    for result in results:
        key = result.stratum or "unclassified"
        bucket = summary.setdefault(key, {
            "total": 0, "settled": 0, "up": 0, "down": 0,
            "incomplete": 0, "invalid": 0, "verified_outcomes": 0,
        })
        bucket["total"] += 1
        if result.status == "settled":
            bucket["settled"] += 1
            bucket[result.outcome or "invalid"] += 1
            if result.verified:
                bucket["verified_outcomes"] += 1
        elif result.status == "settlement_data_incomplete":
            bucket["incomplete"] += 1
        else:
            bucket["invalid"] += 1
    return summary
