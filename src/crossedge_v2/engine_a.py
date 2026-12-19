"""Engine A: TWAP-aware event-driven selective execution (paper only).

The A0-A4 ladder is explicit.  A0 uses the Polymarket midpoint, A1 the shared
B1 pricer, and A2-A4 use :class:`ChronologicalLogistic` models that are fit
strictly in event-time order.  No coefficients are hand-picked: an engine at a
ladder step whose model has not been trained refuses to trade instead of
silently falling back to a simpler model.

Maker-first execution is the default.  A maker order is only considered when
a conservative fill probability is supplied; the order EV is
``P(fill) * E[net value per share | fill]`` and includes adverse selection.
Taker execution is a separate cost benchmark.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from .decisions import (
    CalibrationGate,
    Decision,
    MarketQuotes,
    TokenQuote,
    wilson_lower_bound,
)
from .features import FeatureSnapshot
from .metadata import FeeSchedule, round_to_tick
from .validated_config import load_dataclass_config

__all__ = [
    "ChronologicalLogistic", "EngineAConfig", "EngineA", "load_engine_a_config",
]

_STEPS = frozenset({"A0", "A1", "A2", "A3", "A4"})
_CLIP = 1e-3


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _sigmoid(value: float) -> float:
    if value >= 0.0:
        exp = math.exp(-value)
        return 1.0 / (1.0 + exp)
    exp = math.exp(value)
    return exp / (1.0 + exp)


def _clip(probability: float) -> float:
    return min(max(probability, _CLIP), 1.0 - _CLIP)


def _logit(probability: float) -> float:
    p = _clip(probability)
    return math.log(p / (1.0 - p))


class ChronologicalLogistic:
    """Online logistic regression that refuses to see events out of order."""

    def __init__(
        self,
        feature_names: Sequence[str],
        *,
        learning_rate: float = 0.05,
        l2: float = 0.0,
    ) -> None:
        if isinstance(feature_names, (str, bytes)) or not feature_names:
            raise ValueError("feature_names must be a nonempty sequence")
        names = tuple(feature_names)
        if any(not isinstance(name, str) or not name for name in names):
            raise ValueError("feature names must be nonempty strings")
        if len(set(names)) != len(names):
            raise ValueError("feature names must be unique")
        rate = _finite(learning_rate, "learning_rate")
        if rate <= 0.0:
            raise ValueError("learning_rate must be positive")
        regularization = _finite(l2, "l2")
        if regularization < 0.0:
            raise ValueError("l2 must be non-negative")
        self.feature_names = names
        self.learning_rate = rate
        self.l2 = regularization
        self.intercept = 0.0
        self.weights = {name: 0.0 for name in names}
        self.last_timestamp: datetime | None = None
        self.updates = 0

    @property
    def coefficients(self) -> tuple[float, ...]:
        return (self.intercept,) + tuple(
            self.weights[name] for name in self.feature_names
        )

    def _vector(self, features: Mapping[str, float]) -> list[float]:
        if not isinstance(features, Mapping):
            raise ValueError("features must be a mapping")
        values: list[float] = []
        for name in self.feature_names:
            if name not in features:
                raise ValueError(f"missing feature: {name}")
            values.append(_finite(features[name], name))
        return values

    def predict_logit(self, features: Mapping[str, float]) -> float:
        values = self._vector(features)
        return self.intercept + sum(
            self.weights[name] * value
            for name, value in zip(self.feature_names, values)
        )

    def predict(self, features: Mapping[str, float]) -> float:
        return _sigmoid(self.predict_logit(features))

    def update(
        self, timestamp: Any, features: Mapping[str, float], label: int,
    ) -> None:
        if not isinstance(timestamp, datetime):
            raise ValueError("timestamp must be a datetime")
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("timestamp must be timezone-aware")
        at = timestamp.astimezone(timezone.utc)
        if self.last_timestamp is not None and at <= self.last_timestamp:
            raise ValueError("updates must be strictly chronological")
        if isinstance(label, bool) or label not in (0, 1):
            raise ValueError("label must be 0 or 1")
        values = self._vector(features)
        prediction = _sigmoid(
            self.intercept + sum(
                self.weights[name] * value
                for name, value in zip(self.feature_names, values)
            )
        )
        error = float(label) - prediction
        self.intercept += self.learning_rate * error
        for name, value in zip(self.feature_names, values):
            gradient = error * value - self.l2 * self.weights[name]
            self.weights[name] += self.learning_rate * gradient
        self.last_timestamp = at
        self.updates += 1

    def fit(
        self,
        rows: Iterable[tuple[Any, Mapping[str, float], int]],
    ) -> "ChronologicalLogistic":
        for timestamp, features, label in rows:
            self.update(timestamp, features, label)
        return self


@dataclass(frozen=True)
class EngineAConfig:
    ladder_step: str = "A1"
    min_edge: float = 0.02
    max_spread: float = 0.08
    min_top_depth: float = 5.0
    max_disagreement: float = 0.35
    maker_margin: float = 0.01
    inventory_skew: float = 0.0
    inventory: float = 0.0
    min_fill_probability: float = 0.05
    execution_mode: str = "maker"
    max_entry_price: float = 0.9
    calibration_min_observations: int = 100
    calibration_confidence: float = 0.95
    taker_depth_fraction: float = 0.5
    slippage_per_share: float = 0.0
    adverse_selection_per_share: float = 0.0
    model_version: str = "engine-a-v1"

    def __post_init__(self) -> None:
        if self.ladder_step not in _STEPS:
            raise ValueError(f"ladder_step must be one of {sorted(_STEPS)}")
        for name in (
            "min_edge", "max_spread", "min_top_depth", "max_disagreement",
            "slippage_per_share", "adverse_selection_per_share",
        ):
            if _finite(getattr(self, name), name) < 0.0:
                raise ValueError(f"{name} must be non-negative")
        _finite(self.maker_margin, "maker_margin")
        _finite(self.inventory_skew, "inventory_skew")
        if self.inventory_skew < 0.0:
            raise ValueError("inventory_skew must be non-negative")
        _finite(self.inventory, "inventory")
        probability = _finite(self.min_fill_probability, "min_fill_probability")
        if probability < 0.0 or probability > 1.0:
            raise ValueError("min_fill_probability must be in [0, 1]")
        if self.execution_mode not in ("maker", "taker"):
            raise ValueError("execution_mode must be maker or taker")
        entry = _finite(self.max_entry_price, "max_entry_price")
        if entry < 0.0 or entry > 1.0:
            raise ValueError("max_entry_price must be in [0, 1]")
        if isinstance(self.calibration_min_observations, bool) \
                or not isinstance(self.calibration_min_observations, int) \
                or self.calibration_min_observations < 1:
            raise ValueError("calibration_min_observations must be an integer >= 1")
        if self.calibration_confidence not in (0.90, 0.95):
            raise ValueError("calibration_confidence must be 0.90 or 0.95")
        fraction = _finite(self.taker_depth_fraction, "taker_depth_fraction")
        if not 0.0 < fraction <= 1.0:
            raise ValueError("taker_depth_fraction must be in (0, 1]")
        if not isinstance(self.model_version, str) or not self.model_version.strip():
            raise ValueError("model_version must be nonempty")


class EngineA:
    """Selective execution across the A0-A4 ladder."""

    @staticmethod
    def momentum_feature_names() -> tuple[str, ...]:
        return (
            "return_5s", "return_15s", "return_30s", "return_60s",
            "return_acceleration", "ewma_volatility", "trade_imbalance",
            "obi", "distance_from_strike", "time_remaining",
            "market_probability",
        )

    @staticmethod
    def mean_reversion_feature_names() -> tuple[str, ...]:
        return (
            "zscore", "ema_deviation", "reversal_frequency", "rolling_std",
            "volatility_adjusted_distance", "time_remaining",
            "market_probability",
        )

    @staticmethod
    def meta_feature_names() -> tuple[str, ...]:
        return (
            "logit_base", "logit_momentum", "logit_mean_reversion", "obi",
            "logit_market",
        )

    def __init__(self, config: EngineAConfig,
                 fee_schedule: FeeSchedule) -> None:
        if not isinstance(config, EngineAConfig):
            raise ValueError("config must be EngineAConfig")
        if not isinstance(fee_schedule, FeeSchedule):
            raise ValueError("fee_schedule must be FeeSchedule")
        if not fee_schedule.verified:
            raise ValueError("fee_schedule must be verified")
        self.config = config
        self.fee_schedule = fee_schedule

    @staticmethod
    def _value(snapshot: FeatureSnapshot, name: str,
               quotes: MarketQuotes) -> float:
        mapping = {
            "return_5s": snapshot.returns.get(5),
            "return_15s": snapshot.returns.get(15),
            "return_30s": snapshot.returns.get(30),
            "return_60s": snapshot.returns.get(60),
            "return_acceleration": snapshot.return_acceleration,
            "ewma_volatility": snapshot.ewma_volatility_per_second,
            "trade_imbalance": snapshot.trade_imbalance,
            "obi": snapshot.obi,
            "distance_from_strike": snapshot.distance_from_strike,
            "time_remaining": snapshot.seconds_remaining,
            "market_probability": snapshot.midpoint,
            "zscore": snapshot.zscore,
            "ema_deviation": snapshot.ema_deviation,
            "reversal_frequency": snapshot.reversal_frequency,
            "rolling_std": snapshot.rolling_std,
            "volatility_adjusted_distance": snapshot.volatility_adjusted_distance,
        }
        value = mapping.get(name)
        return 0.0 if value is None else float(value)

    def _momentum_features(self, snapshot: FeatureSnapshot,
                           quotes: MarketQuotes) -> dict[str, float]:
        return {
            name: self._value(snapshot, name, quotes)
            for name in self.momentum_feature_names()
        }

    def _mean_reversion_features(self, snapshot: FeatureSnapshot,
                                 quotes: MarketQuotes) -> dict[str, float]:
        return {
            name: self._value(snapshot, name, quotes)
            for name in self.mean_reversion_feature_names()
        }

    @staticmethod
    def _disagreement(values: Sequence[float | None]) -> float | None:
        present = [value for value in values if value is not None]
        if len(present) < 2:
            return None
        return max(
            abs(a - b) for i, a in enumerate(present) for b in present[i + 1:]
        )

    def decide(
        self,
        snapshot: FeatureSnapshot,
        quotes: MarketQuotes,
        *,
        fill_probability: float | None,
        calibration: CalibrationGate | None,
        momentum_model: ChronologicalLogistic | None = None,
        mean_reversion_model: ChronologicalLogistic | None = None,
        meta_model: ChronologicalLogistic | None = None,
    ) -> Decision:
        if not isinstance(snapshot, FeatureSnapshot):
            raise ValueError("snapshot must be FeatureSnapshot")
        if not isinstance(quotes, MarketQuotes):
            raise ValueError("quotes must be MarketQuotes")
        if calibration is not None and not isinstance(calibration, CalibrationGate):
            raise ValueError("calibration must be CalibrationGate or None")
        for name, model in (
            ("momentum", momentum_model),
            ("mean_reversion", mean_reversion_model),
            ("meta", meta_model),
        ):
            if model is not None and not isinstance(model, ChronologicalLogistic):
                raise ValueError(f"{name}_model must be ChronologicalLogistic")
        cfg = self.config
        reasons: list[str] = []
        gates: dict[str, bool] = {}
        assumptions = [
            "queue_position_unobservable",
            "latency_scenario_not_measured",
            "maker_rebate_excluded",
            "no_coefficients_hardcoded",
        ]

        gates["data_valid"] = snapshot.data_valid
        if not snapshot.data_valid:
            reasons.extend(snapshot.critical_reasons or ("data_invalid",))
        if not snapshot.availability.get("settlement_reference_available", False) \
                and snapshot.reference_role != "proxy_shadow":
            reasons.append("settlement_reference_unavailable")

        market_probability = snapshot.midpoint
        base_probability = snapshot.b1_probability_up
        momentum_probability = None
        mean_reversion_probability = None
        meta_probability = None
        if cfg.ladder_step in ("A2", "A3", "A4"):
            if momentum_model is None:
                reasons.append("momentum_model_unavailable")
            else:
                momentum_probability = momentum_model.predict(
                    self._momentum_features(snapshot, quotes))
        if cfg.ladder_step in ("A3", "A4"):
            if mean_reversion_model is None:
                reasons.append("mean_reversion_model_unavailable")
            else:
                mean_reversion_probability = mean_reversion_model.predict(
                    self._mean_reversion_features(snapshot, quotes))
        if cfg.ladder_step == "A4":
            if meta_model is None:
                reasons.append("meta_model_unavailable")
            elif None in (base_probability, momentum_probability,
                          mean_reversion_probability, market_probability):
                reasons.append("meta_component_unavailable")
            else:
                meta_probability = meta_model.predict({
                    "logit_base": _logit(base_probability),
                    "logit_momentum": _logit(momentum_probability),
                    "logit_mean_reversion": _logit(mean_reversion_probability),
                    "obi": self._value(snapshot, "obi", quotes),
                    "logit_market": _logit(market_probability),
                })

        if cfg.ladder_step == "A0":
            fair = market_probability
        elif cfg.ladder_step == "A1":
            fair = base_probability
        elif cfg.ladder_step == "A2":
            fair = momentum_probability
        elif cfg.ladder_step == "A3":
            fair = mean_reversion_probability
        else:
            fair = meta_probability
        if fair is None:
            reasons.append("fair_value_unavailable")

        disagreement = self._disagreement([
            market_probability, base_probability,
            momentum_probability, mean_reversion_probability,
        ])
        if disagreement is not None and disagreement > cfg.max_disagreement:
            reasons.append("model_disagreement")
            gates["model_disagreement"] = False
        else:
            gates["model_disagreement"] = True

        if fill_probability is None:
            reasons.append("fill_probability_unavailable")
            gates["fill_probability"] = False
        else:
            fill_probability = _finite(fill_probability, "fill_probability")
            if not 0.0 <= fill_probability <= 1.0:
                raise ValueError("fill_probability must be in [0, 1]")
            gates["fill_probability"] = fill_probability >= cfg.min_fill_probability
            if not gates["fill_probability"]:
                reasons.append("fill_probability_too_low")

        calibration_ok = False
        if calibration is None:
            reasons.append("calibration_unavailable")
        elif calibration.observations < cfg.calibration_min_observations:
            reasons.append("calibration_sample_too_small")
        else:
            lower = wilson_lower_bound(
                calibration.wins, calibration.observations,
                calibration.confidence,
            )
            if lower is None:
                reasons.append("calibration_unavailable")
            else:
                calibration_ok = True

        candidates: list[dict[str, Any]] = []
        if fair is not None:
            for quote, is_up in ((quotes.up, True), (quotes.down, False)):
                token_fair = fair if is_up else 1.0 - fair
                spread = quote.ask - quote.bid
                spread_ok = spread <= cfg.max_spread
                depth_ok = (
                    quote.bid_size >= cfg.min_top_depth
                    if cfg.execution_mode == "maker"
                    else quote.ask_size >= cfg.min_top_depth
                )
                if cfg.execution_mode == "maker":
                    raw_limit = quote.bid - cfg.maker_margin - (
                        cfg.inventory_skew * cfg.inventory if is_up
                        else -cfg.inventory_skew * cfg.inventory
                    )
                    limit = round_to_tick(
                        max(min(raw_limit, 1.0), 0.0), quotes.tick_size,
                        side="BUY", mode="conservative",
                    )
                    post_only_ok = limit < quote.ask
                    price = limit
                    fee = self.fee_schedule.fee_per_share(price, role="maker")
                    edge_value = token_fair - price - fee \
                        - cfg.adverse_selection_per_share
                    expected_edge = (
                        fill_probability * edge_value
                        if fill_probability is not None else None
                    )
                else:
                    price = quote.ask
                    post_only_ok = True
                    fee = self.fee_schedule.fee_per_share(price, role="taker")
                    edge_value = token_fair - price - fee \
                        - cfg.slippage_per_share - cfg.adverse_selection_per_share
                    expected_edge = edge_value
                price_ok = price <= cfg.max_entry_price
                calibration_token_ok = calibration_ok
                if calibration_ok and calibration is not None:
                    lower = wilson_lower_bound(
                        calibration.wins, calibration.observations,
                        calibration.confidence,
                    )
                    calibration_token_ok = (
                        lower is not None and lower > price + fee
                    )
                    if not calibration_token_ok:
                        reasons.append("calibration_tail_gate_failed")
                candidates.append({
                    "quote": quote, "fair": token_fair, "price": price,
                    "fee": fee, "edge": edge_value, "expected_edge": expected_edge,
                    "spread_ok": spread_ok, "depth_ok": depth_ok,
                    "post_only_ok": post_only_ok, "price_ok": price_ok,
                    "calibration_ok": calibration_token_ok,
                })
                if not spread_ok:
                    reasons.append("spread_too_wide")
                if not depth_ok:
                    reasons.append("insufficient_depth")
                if not post_only_ok:
                    reasons.append("post_only_would_cross")
                if not price_ok:
                    reasons.append("entry_price_too_high")

        eligible = [
            candidate for candidate in candidates
            if candidate["spread_ok"] and candidate["depth_ok"]
            and candidate["post_only_ok"] and candidate["price_ok"]
            and candidate["calibration_ok"] and candidate["expected_edge"] is not None
            and candidate["expected_edge"] >= cfg.min_edge
            and gates.get("model_disagreement", False)
            and gates.get("fill_probability", False)
            and snapshot.data_valid
        ]
        best = None
        if eligible:
            best = max(
                eligible,
                key=lambda c: (c["expected_edge"], c["quote"].token_id),
            )
            action = "BUY"
            token_id: str | None = best["quote"].token_id
            executable: float | None = best["price"]
            theoretical: float | None = best["fair"] - best["price"]
            execution_edge: float | None = best["expected_edge"]
            fee: float | None = best["fee"]
        else:
            action = "DATA_INVALID" if not snapshot.data_valid else "NO_TRADE"
            token_id = None
            executable = None
            theoretical = None
            execution_edge = None
            fee = None
        return Decision(
            timestamp=snapshot.as_of,
            engine="A",
            model_version=cfg.model_version,
            market_id=quotes.market_id,
            token_id=token_id,
            action=action,
            liquidity_role=cfg.execution_mode if action == "BUY" else None,
            probability_up=fair,
            fair_value=fair if best is None else best["fair"],
            executable_price=executable,
            theoretical_edge=theoretical,
            fee_per_share=fee,
            slippage_per_share=cfg.slippage_per_share,
            adverse_selection_per_share=cfg.adverse_selection_per_share,
            execution_adjusted_edge=execution_edge,
            b1_probability=base_probability,
            b1_z=snapshot.b1_z,
            b1_z_adjusted=snapshot.b1_z,
            tail_adjusted=False,
            gates=gates,
            reasons=tuple(dict.fromkeys(reasons)),
            assumptions=tuple(assumptions),
            model_step=cfg.ladder_step,
            momentum_probability=momentum_probability,
            mean_reversion_probability=mean_reversion_probability,
            meta_probability=meta_probability,
            market_probability=market_probability,
            disagreement=disagreement,
        )


def load_engine_a_config(path: str | Path) -> EngineAConfig:
    return load_dataclass_config(path, EngineAConfig)
