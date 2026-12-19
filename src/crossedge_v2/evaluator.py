"""Identical-condition evaluator for Engines A and B (paper only).

The evaluator reads only decision logs, paper fills, and Chainlink-settled
outcomes.  It refuses to compare runs that do not share the same market
windows, outcomes, fee model, fill model, latency scenario, queue model, and
model-input source.  A public spot-TWAP proxy may be a model input in a shadow
run, but it is never accepted as a settlement source.

Metrics include Brier score, log loss, calibration error, gross/net PnL,
fill-conditioned EV, adverse-selection markouts, drawdown, win/loss asymmetry,
one-sided vs paired fills, effective sample size, and day-block bootstrap
confidence intervals.  The conservative fill model is always reported first.
"""

from __future__ import annotations

import json
import math
import random
from dataclasses import dataclass, field
from datetime import date as date_type, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from .features import CHAINLINK_REFERENCE_SOURCES, PROXY_SHADOW_SOURCE
from .timeutil import format_utc, parse_utc
from .validated_config import load_dataclass_config

__all__ = [
    "EvaluatorError", "Conditions", "EvalPrediction", "EvalFill", "EngineRun",
    "EvaluationConfig", "EvaluationReport", "evaluate_engines",
    "load_evaluation_config",
]


class EvaluatorError(ValueError):
    """Non-identical or invalid evaluation inputs."""


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _aware(value: Any, name: str) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError(f"{name} must be a timezone-aware datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware UTC")
    return value.astimezone(timezone.utc)


def _day(value: Any, name: str = "day") -> str:
    if not isinstance(value, str):
        raise ValueError(f"{name} must be an ISO date string")
    try:
        return date_type.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise ValueError(f"{name} must be an ISO date string") from exc


def _nonempty(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be nonempty")
    return value.strip()


@dataclass(frozen=True)
class Conditions:
    fee_model: str
    fill_model: str
    latency_ms: float
    queue_model: str
    settlement_source: str = "chainlink_btc_usd"
    model_input_source: str = "chainlink_btc_usd"

    def __post_init__(self) -> None:
        for name in (
            "fee_model", "fill_model", "queue_model", "settlement_source",
            "model_input_source",
        ):
            _nonempty(getattr(self, name), name)
        if _finite(self.latency_ms, "latency_ms") < 0.0:
            raise ValueError("latency_ms must be non-negative")

    def to_dict(self) -> dict[str, Any]:
        return {
            "fee_model": self.fee_model,
            "fill_model": self.fill_model,
            "latency_ms": self.latency_ms,
            "queue_model": self.queue_model,
            "settlement_source": self.settlement_source,
            "model_input_source": self.model_input_source,
        }


@dataclass(frozen=True)
class EvalPrediction:
    prediction_id: str
    engine: str
    market_id: str
    window_id: str
    day: str
    timestamp: datetime
    probability_up: float
    action: str
    z: float | None = None
    phase: str = ""
    fair_value: float | None = None
    executable_price: float | None = None
    execution_adjusted_edge: float | None = None

    def __post_init__(self) -> None:
        for name in ("prediction_id", "engine", "market_id", "window_id"):
            _nonempty(getattr(self, name), name)
        _day(self.day)
        _aware(self.timestamp, "timestamp")
        probability = _finite(self.probability_up, "probability_up")
        if probability < 0.0 or probability > 1.0:
            raise ValueError("probability_up must be in [0, 1]")
        if self.action not in ("BUY", "NO_TRADE", "DATA_INVALID", "RISK_BLOCKED"):
            raise ValueError("invalid action")
        if self.z is not None:
            _finite(self.z, "z")
        if self.fair_value is not None:
            _finite(self.fair_value, "fair_value")
        if self.executable_price is not None:
            _finite(self.executable_price, "executable_price")
        if self.execution_adjusted_edge is not None:
            _finite(self.execution_adjusted_edge, "execution_adjusted_edge")


@dataclass(frozen=True)
class EvalFill:
    fill_id: str
    engine: str
    market_id: str
    window_id: str
    day: str
    timestamp: datetime
    token_id: str
    side: str
    price: float
    shares: float
    fee_usd: float
    pnl_usd: float
    markouts: Mapping[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in ("fill_id", "engine", "market_id", "window_id", "token_id"):
            _nonempty(getattr(self, name), name)
        _day(self.day)
        _aware(self.timestamp, "timestamp")
        if self.side not in ("BUY", "SELL"):
            raise ValueError("side must be BUY or SELL")
        price = _finite(self.price, "price")
        if price < 0.0 or price > 1.0:
            raise ValueError("price must be in [0, 1]")
        if _finite(self.shares, "shares") <= 0.0:
            raise ValueError("shares must be positive")
        if _finite(self.fee_usd, "fee_usd") < 0.0:
            raise ValueError("fee_usd must be non-negative")
        _finite(self.pnl_usd, "pnl_usd")
        if not isinstance(self.markouts, Mapping):
            raise ValueError("markouts must be a mapping")
        for horizon, value in self.markouts.items():
            _nonempty(horizon, "markout horizon")
            _finite(value, f"markout {horizon}")


@dataclass(frozen=True)
class EngineRun:
    engine: str
    conditions: Conditions
    windows: Mapping[str, str]
    predictions: tuple[EvalPrediction, ...]
    fills: tuple[EvalFill, ...]
    config_count: int = 1
    model_version: str = ""

    def __post_init__(self) -> None:
        _nonempty(self.engine, "engine")
        if not isinstance(self.conditions, Conditions):
            raise ValueError("conditions must be Conditions")
        if not isinstance(self.windows, Mapping) or not self.windows:
            raise ValueError("windows must be a nonempty mapping")
        normalized: dict[str, str] = {}
        for window_id, outcome in self.windows.items():
            _nonempty(window_id, "window_id")
            if outcome not in ("up", "down"):
                raise ValueError("window outcomes must be up or down")
            normalized[window_id] = outcome
        if not isinstance(self.predictions, tuple) or not all(
            isinstance(p, EvalPrediction) for p in self.predictions
        ):
            raise ValueError("predictions must be a tuple of EvalPrediction")
        if not isinstance(self.fills, tuple) or not all(
            isinstance(f, EvalFill) for f in self.fills
        ):
            raise ValueError("fills must be a tuple of EvalFill")
        for prediction in self.predictions:
            if prediction.window_id not in normalized:
                raise ValueError("prediction references an unknown window")
            if prediction.engine != self.engine:
                raise ValueError("prediction engine does not match run")
        for fill in self.fills:
            if fill.window_id not in normalized:
                raise ValueError("fill references an unknown window")
            if fill.engine != self.engine:
                raise ValueError("fill engine does not match run")
        if isinstance(self.config_count, bool) or not isinstance(self.config_count, int) \
                or self.config_count < 0:
            raise ValueError("config_count must be an integer >= 0")
        if self.model_version and not isinstance(self.model_version, str):
            raise ValueError("model_version must be a string")


@dataclass(frozen=True)
class EvaluationConfig:
    bootstrap_iterations: int = 1000
    bootstrap_seed: int = 7
    confidence: float = 0.95
    min_fills: int = 400
    min_days: int = 10
    ece_bins: int = 10
    engine_b_config_budget: int = 12
    engine_a_config_budget: int = 12

    def __post_init__(self) -> None:
        if isinstance(self.bootstrap_iterations, bool) \
                or not isinstance(self.bootstrap_iterations, int) \
                or self.bootstrap_iterations < 1:
            raise ValueError("bootstrap_iterations must be an integer >= 1")
        if isinstance(self.bootstrap_seed, bool) \
                or not isinstance(self.bootstrap_seed, int):
            raise ValueError("bootstrap_seed must be an integer")
        if self.confidence not in (0.90, 0.95):
            raise ValueError("confidence must be 0.90 or 0.95")
        for name in ("min_fills", "min_days", "ece_bins",
                     "engine_b_config_budget", "engine_a_config_budget"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be an integer >= 1")


def _percentile(sorted_values: Sequence[float], q: float) -> float:
    if not sorted_values:
        raise ValueError("percentile of empty sequence")
    if len(sorted_values) == 1:
        return sorted_values[0]
    position = (len(sorted_values) - 1) * q
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    if lower == upper:
        return sorted_values[lower]
    weight = position - lower
    return sorted_values[lower] * (1.0 - weight) + sorted_values[upper] * weight


def _bootstrap_mean_by_day(
    values_by_day: Mapping[str, Sequence[float]],
    *,
    iterations: int,
    seed: int,
    confidence: float,
) -> tuple[float | None, float | None]:
    days = sorted(day for day, values in values_by_day.items() if values)
    if not days:
        return None, None
    rng = random.Random(seed)
    means: list[float] = []
    for _ in range(iterations):
        sample = [days[rng.randrange(len(days))] for _ in days]
        values = [value for day in sample for value in values_by_day[day]]
        if values:
            means.append(sum(values) / len(values))
    if not means:
        return None, None
    means.sort()
    alpha = (1.0 - confidence) / 2.0
    return _percentile(means, alpha), _percentile(means, 1.0 - alpha)


def _calibration_metrics(
    predictions: Sequence[EvalPrediction],
    windows: Mapping[str, str],
    bins: int,
) -> dict[str, Any]:
    if not predictions:
        return {
            "prediction_count": 0, "brier_score": None, "log_loss": None,
            "expected_calibration_error": None, "reliability": [],
        }
    brier = 0.0
    log_loss = 0.0
    buckets: dict[int, list[tuple[float, int]]] = {}
    for prediction in predictions:
        outcome = 1 if windows[prediction.window_id] == "up" else 0
        probability = min(max(prediction.probability_up, 1e-12), 1.0 - 1e-12)
        brier += (probability - outcome) ** 2
        log_loss -= (
            outcome * math.log(probability)
            + (1 - outcome) * math.log(1.0 - probability)
        )
        index = min(int(probability * bins), bins - 1)
        buckets.setdefault(index, []).append((probability, outcome))
    count = len(predictions)
    ece = 0.0
    reliability = []
    for index in sorted(buckets):
        entries = buckets[index]
        mean_probability = sum(p for p, _ in entries) / len(entries)
        mean_outcome = sum(y for _, y in entries) / len(entries)
        ece += len(entries) / count * abs(mean_probability - mean_outcome)
        reliability.append({
            "bucket": index,
            "count": len(entries),
            "mean_probability": mean_probability,
            "empirical_win_rate": mean_outcome,
        })
    return {
        "prediction_count": count,
        "brier_score": brier / count,
        "log_loss": log_loss / count,
        "expected_calibration_error": ece,
        "reliability": reliability,
    }


def _fill_metrics(
    fills: Sequence[EvalFill],
    config: EvaluationConfig,
    confidence: float,
) -> dict[str, Any]:
    count = len(fills)
    if count == 0:
        return {
            "fill_count": 0, "gross_pnl_usd": 0.0, "net_pnl_usd": 0.0,
            "net_pnl_per_share": None, "net_pnl_per_fill": None,
            "net_pnl_per_market": None, "win_rate": None,
            "average_win_usd": None, "average_loss_usd": None,
            "payoff_asymmetry": None, "max_drawdown_usd": 0.0,
            "effective_sample_size": 0.0,
            "bootstrap_ci": None, "markout_mean": {},
            "markout_coverage": {}, "adverse_selection_fill_share": 0.0,
            "one_sided_fill_count": 0, "paired_fill_count": 0,
        }
    net = sum(fill.pnl_usd for fill in fills)
    fees = sum(fill.fee_usd for fill in fills)
    shares = sum(fill.shares for fill in fills)
    wins = [fill.pnl_usd for fill in fills if fill.pnl_usd > 0.0]
    losses = [fill.pnl_usd for fill in fills if fill.pnl_usd < 0.0]
    average_win = sum(wins) / len(wins) if wins else None
    average_loss = sum(losses) / len(losses) if losses else None
    payoff = (
        average_win / abs(average_loss)
        if average_win is not None and average_loss not in (None, 0.0) else None
    )
    ordered = sorted(fills, key=lambda fill: fill.timestamp)
    cumulative = 0.0
    peak = 0.0
    drawdown = 0.0
    for fill in ordered:
        cumulative += fill.pnl_usd
        peak = max(peak, cumulative)
        drawdown = max(drawdown, peak - cumulative)
    values_by_day: dict[str, list[float]] = {}
    for fill in fills:
        values_by_day.setdefault(fill.day, []).append(fill.pnl_usd)
    day_sums = [sum(values) for values in values_by_day.values()]
    total = sum(day_sums)
    square_sum = sum(value * value for value in day_sums)
    ess = (total * total / square_sum) if square_sum > 0.0 else 0.0
    lower, upper = _bootstrap_mean_by_day(
        values_by_day, iterations=config.bootstrap_iterations,
        seed=config.bootstrap_seed, confidence=confidence,
    )
    horizons = sorted({
        horizon for fill in fills for horizon in fill.markouts
    })
    markout_mean: dict[str, float] = {}
    markout_coverage: dict[str, float] = {}
    for horizon in horizons:
        values = [
            fill.markouts[horizon] for fill in fills if horizon in fill.markouts
        ]
        markout_mean[horizon] = sum(values) / len(values)
        markout_coverage[horizon] = len(values) / count
    adverse = sum(
        1 for fill in fills if any(value < 0.0 for value in fill.markouts.values())
    )
    per_window: dict[str, set[str]] = {}
    for fill in fills:
        per_window.setdefault(fill.window_id, set()).add(fill.token_id)
    one_sided = sum(
        1 for fill in fills if len(per_window[fill.window_id]) == 1
    )
    paired = count - one_sided
    return {
        "fill_count": count,
        "gross_pnl_usd": net + fees,
        "net_pnl_usd": net,
        "net_pnl_per_share": net / shares,
        "net_pnl_per_fill": net / count,
        "net_pnl_per_market": net / len({fill.market_id for fill in fills}),
        "win_rate": len(wins) / count,
        "average_win_usd": average_win,
        "average_loss_usd": average_loss,
        "payoff_asymmetry": payoff,
        "max_drawdown_usd": drawdown,
        "effective_sample_size": ess,
        "bootstrap_ci": [lower, upper] if lower is not None else None,
        f"bootstrap_ci_{int(round(confidence * 100))}": (
            [lower, upper] if lower is not None else None
        ),
        "markout_mean": markout_mean,
        "markout_coverage": markout_coverage,
        "adverse_selection_fill_share": adverse / count,
        "one_sided_fill_count": one_sided,
        "paired_fill_count": paired,
    }


def _verdict(
    metrics: Mapping[str, Any],
    *,
    engine: str,
    config: EvaluationConfig,
    sensitivity_metrics: Sequence[Mapping[str, Any]],
) -> tuple[str, list[str]]:
    reasons: list[str] = []
    fills = int(metrics["fill_count"])
    days = int(metrics.get("contributing_days", 0))
    ci = metrics.get("bootstrap_ci")
    if fills < config.min_fills:
        reasons.append(f"fill_sample_{fills}_below_{config.min_fills}")
    if days < config.min_days:
        reasons.append(f"day_blocks_{days}_below_{config.min_days}")
    if fills < config.min_fills or days < config.min_days or not ci:
        return "INSUFFICIENT_EVIDENCE", reasons or ["insufficient_independent_sample"]
    lower, upper = ci
    if lower > 0.0:
        fragile_reasons = []
        for sensitivity in sensitivity_metrics:
            sensitivity_ci = sensitivity.get("bootstrap_ci")
            if sensitivity_ci is None or sensitivity_ci[0] <= 0.0 \
                    or sensitivity.get("net_pnl_per_fill", 0.0) <= 0.0:
                fragile_reasons.append("fragile_edge_disappears_under_worse_latency_or_fill_model")
                break
        if fragile_reasons:
            return "FRAGILE", fragile_reasons
        return "POSITIVE_EDGE_SUPPORTED", ["bootstrap_lower_bound_above_zero"]
    if upper < 0.0:
        return "NEGATIVE_EDGE", ["bootstrap_upper_bound_below_zero"]
    reasons.append("confidence_interval_contains_zero")
    return "INSUFFICIENT_EVIDENCE", reasons


@dataclass(frozen=True)
class EvaluationReport:
    engines: Mapping[str, Mapping[str, Any]]
    head_to_head: Mapping[str, Any]
    multiple_comparisons: Mapping[str, Any]
    primary_fill_model: str
    assumptions: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "primary_fill_model": self.primary_fill_model,
            "conservative_first": self.primary_fill_model == "conservative",
            "engines": {name: dict(payload) for name, payload in self.engines.items()},
            "head_to_head": dict(self.head_to_head),
            "multiple_comparisons": dict(self.multiple_comparisons),
            "unverified_assumptions_in_force": list(self.assumptions),
        }

    def render_markdown(self) -> str:
        lines = [
            "# CrossEdge v2 identical-condition evaluation",
            "",
            f"- Primary fill model: **{self.primary_fill_model}** "
            f"(conservative first: {self.primary_fill_model == 'conservative'})",
            "- Mode: paper-only research; no live orders or wallet capability.",
            "",
            "## Unverified assumptions in force",
            "",
        ]
        for assumption in self.assumptions:
            lines.append(f"- {assumption}")
        lines.append("")
        for engine in sorted(self.engines):
            metrics = self.engines[engine]
            lines.extend([
                f"## Engine {engine}: {metrics['verdict']}",
                "",
                f"- Fills: {metrics['fill_count']} across "
                f"{metrics.get('contributing_days', 0)} day blocks",
                f"- Net PnL: {metrics['net_pnl_usd']:.4f} USD; "
                f"per fill: {metrics.get('net_pnl_per_fill')}",
                f"- Bootstrap CI: {metrics.get('bootstrap_ci')}",
                f"- Brier: {metrics.get('brier_score')}; "
                f"log loss: {metrics.get('log_loss')}; "
                f"ECE: {metrics.get('expected_calibration_error')}",
                f"- **ADVERSE SELECTION** fill share: "
                f"{metrics['adverse_selection_fill_share']:.3f}; "
                f"markouts: {metrics['markout_mean']}",
                f"- Verdict reasons: {', '.join(metrics['verdict_reasons'])}",
                "",
            ])
        head = self.head_to_head
        lines.extend([
            "## Head-to-head A vs B",
            "",
            f"- Paired predictions: {head['paired_predictions']}",
            f"- Brier difference (B - A) CI: {head['brier_difference_ci']}",
            f"- Conclusion: **{head['conclusion']}**",
            "",
            "## Multiple-comparison disclosure",
            "",
            f"- Configurations per engine: {self.multiple_comparisons['per_engine']}",
            f"- Total: {self.multiple_comparisons['total_configurations']} "
            f"(within budget: {self.multiple_comparisons['within_budget']})",
            "",
            "A negative or inconclusive result is a successful research outcome.",
            "",
        ])
        return "\n".join(lines)


def _validate_identical(run_a: EngineRun, run_b: EngineRun) -> None:
    if not isinstance(run_a, EngineRun) or not isinstance(run_b, EngineRun):
        raise EvaluatorError("both inputs must be EngineRun")
    if run_a.engine == run_b.engine:
        raise EvaluatorError("engines must be distinct")
    for run in (run_a, run_b):
        if run.conditions.settlement_source not in CHAINLINK_REFERENCE_SOURCES:
            raise EvaluatorError(
                "settlement_source must be a Chainlink reference; the public "
                "spot-TWAP proxy is a shadow model input and never settles"
            )
        if run.conditions.model_input_source not in (
            CHAINLINK_REFERENCE_SOURCES | {PROXY_SHADOW_SOURCE}
        ):
            raise EvaluatorError("unknown model_input_source")
    if run_a.conditions != run_b.conditions:
        raise EvaluatorError(
            "engines must run under identical conditions (fee/fill/latency/"
            "queue/settlement/model-input)"
        )
    if dict(run_a.windows) != dict(run_b.windows):
        raise EvaluatorError("engines must share identical windows and outcomes")


def _head_to_head(
    run_a: EngineRun, run_b: EngineRun, config: EvaluationConfig,
) -> dict[str, Any]:
    # Pair the same decision moment, not merely the same market window: a
    # window can have several snapshots at different times remaining.
    a_by_window = {
        (prediction.window_id, prediction.timestamp): prediction
        for prediction in sorted(run_a.predictions,
                                 key=lambda p: (p.window_id, p.timestamp,
                                                p.prediction_id))
    }
    b_by_window = {
        (prediction.window_id, prediction.timestamp): prediction
        for prediction in sorted(run_b.predictions,
                                 key=lambda p: (p.window_id, p.timestamp,
                                                p.prediction_id))
    }
    common = sorted(set(a_by_window) & set(b_by_window))
    if not common:
        return {
            "paired_predictions": 0,
            "mean_brier_difference": None,
            "brier_difference_ci": None,
            "conclusion": "neither",
            "note": "no paired predictions on identical windows",
        }
    differences_by_day: dict[str, list[float]] = {}
    for window_id, timestamp in common:
        outcome = 1 if run_a.windows[window_id] == "up" else 0
        a = a_by_window[(window_id, timestamp)]
        b = b_by_window[(window_id, timestamp)]
        brier_a = (a.probability_up - outcome) ** 2
        brier_b = (b.probability_up - outcome) ** 2
        differences_by_day.setdefault(a.day, []).append(brier_b - brier_a)
    lower, upper = _bootstrap_mean_by_day(
        differences_by_day, iterations=config.bootstrap_iterations,
        seed=config.bootstrap_seed + 1, confidence=config.confidence,
    )
    day_blocks = len(differences_by_day)
    if day_blocks < 2:
        # A one-day bootstrap resamples the same block and has a degenerate
        # interval; it cannot support a winner claim.
        conclusion = "neither"
        note = (
            "fewer than two independent day blocks; no winner may be named"
        )
    elif lower is not None and lower > 0.0:
        conclusion = "A"
        note = "day-block bootstrap CI excludes zero in favor of A"
    elif upper is not None and upper < 0.0:
        conclusion = "B"
        note = "day-block bootstrap CI excludes zero in favor of B"
    else:
        conclusion = "neither"
        note = "day-block bootstrap CI contains zero"
    all_values = [value for values in differences_by_day.values()
                  for value in values]
    return {
        "paired_predictions": len(common),
        "day_blocks": day_blocks,
        "mean_brier_difference": sum(all_values) / len(all_values),
        "brier_difference_ci": [lower, upper] if lower is not None else None,
        "difference_definition": "Brier(B) - Brier(A); negative favors B",
        "conclusion": conclusion,
        "note": note,
    }


def evaluate_engines(
    run_a: EngineRun,
    run_b: EngineRun,
    *,
    config: EvaluationConfig | None = None,
    sensitivity_runs: Iterable[EngineRun] = (),
) -> EvaluationReport:
    """Evaluate both engines under identical conditions and report verdicts."""
    cfg = config if config is not None else EvaluationConfig()
    if not isinstance(cfg, EvaluationConfig):
        raise ValueError("config must be EvaluationConfig")
    _validate_identical(run_a, run_b)
    sensitivities = tuple(sensitivity_runs)
    for run in sensitivities:
        if not isinstance(run, EngineRun):
            raise EvaluatorError("sensitivity_runs must be EngineRun instances")

    def metrics_for(run: EngineRun,
                    variants: Sequence[EngineRun]) -> dict[str, Any]:
        metrics = _calibration_metrics(run.predictions, run.windows, cfg.ece_bins)
        metrics.update(_fill_metrics(run.fills, cfg, cfg.confidence))
        metrics["contributing_days"] = len({fill.day for fill in run.fills})
        attempts = sum(1 for p in run.predictions if p.action == "BUY")
        metrics["tradable_opportunities"] = attempts
        metrics["fill_rate"] = (
            len(run.fills) / attempts if attempts else None
        )
        metrics["fill_conditioned_ev"] = metrics["net_pnl_per_fill"]
        metrics["config_count"] = run.config_count
        metrics["model_version"] = run.model_version
        metrics["engine"] = run.engine
        variant_metrics = []
        for variant in variants:
            if variant.engine != run.engine:
                continue
            item = _fill_metrics(variant.fills, cfg, cfg.confidence)
            item["contributing_days"] = len({fill.day for fill in variant.fills})
            item["conditions"] = variant.conditions.to_dict()
            variant_metrics.append(item)
        verdict, reasons = _verdict(
            metrics, engine=run.engine, config=cfg,
            sensitivity_metrics=variant_metrics,
        )
        metrics["verdict"] = verdict
        metrics["verdict_reasons"] = reasons
        metrics["sensitivity"] = variant_metrics
        return metrics

    engine_metrics = {
        run_a.engine: metrics_for(run_a, sensitivities),
        run_b.engine: metrics_for(run_b, sensitivities),
    }
    per_engine_configs = {
        run_a.engine: run_a.config_count,
        run_b.engine: run_b.config_count,
    }
    budgets = {
        "A": cfg.engine_a_config_budget,
        "B": cfg.engine_b_config_budget,
    }
    within_budget = all(
        count <= budgets.get(engine, 0)
        for engine, count in per_engine_configs.items()
    )
    multiple_comparisons = {
        "per_engine": per_engine_configs,
        "budgets": budgets,
        "total_configurations": sum(per_engine_configs.values()),
        "within_budget": within_budget,
    }
    assumptions = (
        "queue position is unobservable; every queue-dependent result is uncertain",
        "latency scenarios are assumptions, not measured venue latency",
        "maker rebates are excluded from the base case (rebate = 0)",
        "Chainlink-settled replay metrics are kept separate from public "
        "spot-TWAP proxy shadow runs; the proxy never settles",
        "legacy provisional settlement stratum is reported separately from verified",
        "the sealed 2026-11-01..27 holdout was not read for this report",
    )
    return EvaluationReport(
        engines=engine_metrics,
        head_to_head=_head_to_head(run_a, run_b, cfg),
        multiple_comparisons=multiple_comparisons,
        primary_fill_model=run_a.conditions.fill_model,
        assumptions=assumptions,
    )


def load_evaluation_config(path: str | Path) -> EvaluationConfig:
    return load_dataclass_config(path, EvaluationConfig)
