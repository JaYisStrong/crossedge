"""Engine B: late-window fair-value sniper (paper only).

B0/B1 probability comes from the shared B1 pricer in :mod:`b1`; tail handling
is configurable (Gaussian baseline, volatility multiplier, or Student-t) and
chosen by calibration quality elsewhere, never by PnL.  Entry gates are all
logged.  A public Binance+Coinbase TWAP proxy may be a model input only when
the strict spot-vs-TWAP strike-agreement filter passes; it can never settle a
market and is never labelled Chainlink.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .b1 import normal_cdf
from .decisions import (
    CalibrationGate,
    Decision,
    MarketQuotes,
    TokenQuote,
    wilson_lower_bound,
)
from .features import FeatureSnapshot
from .metadata import FeeSchedule
from .validated_config import load_dataclass_config

__all__ = [
    "EngineBConfig", "EngineB", "MarketQuotes", "TokenQuote",
    "CalibrationGate", "student_t_cdf", "load_engine_b_config",
]

_TAIL_MODES = frozenset({"gaussian", "volatility_multiplier", "student_t"})


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _beta_continued_fraction(a: float, b: float, x: float) -> float:
    """Lentz continued fraction for the incomplete beta function."""
    tiny = 1e-300
    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < tiny:
        d = tiny
    d = 1.0 / d
    h = d
    for m in range(1, 200):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < tiny:
            d = tiny
        c = 1.0 + aa / c
        if abs(c) < tiny:
            c = tiny
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < tiny:
            d = tiny
        c = 1.0 + aa / c
        if abs(c) < tiny:
            c = tiny
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < 3e-14:
            break
    return h


def _regularized_beta(a: float, b: float, x: float) -> float:
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    log_front = (
        math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b)
        + a * math.log(x) + b * math.log1p(-x)
    )
    front = math.exp(log_front)
    if x < (a + 1.0) / (a + b + 2.0):
        return front * _beta_continued_fraction(a, b, x) / a
    return 1.0 - front * _beta_continued_fraction(b, a, 1.0 - x) / b


def student_t_cdf(t: float, df: float) -> float:
    """Student-t CDF for positive degrees of freedom."""
    value = _finite(t, "t")
    degrees = _finite(df, "df")
    if degrees <= 0.0:
        raise ValueError("df must be positive")
    x = degrees / (degrees + value * value)
    tail = 0.5 * _regularized_beta(degrees / 2.0, 0.5, x)
    return 1.0 - tail if value >= 0.0 else tail


@dataclass(frozen=True)
class EngineBConfig:
    min_remaining_seconds: float = 10.0
    max_remaining_seconds: float = 60.0
    absolute_min_remaining_seconds: float = 5.0
    min_abs_z: float = 1.5
    min_edge: float = 0.02
    max_spread: float = 0.08
    min_top_depth: float = 5.0
    max_entry_price: float = 0.9
    min_probability: float = 0.0
    max_probability: float = 1.0
    tail_mode: str = "gaussian"
    tail_volatility_multiplier: float = 1.0
    student_t_df: float = 6.0
    calibration_min_observations: int = 100
    calibration_confidence: float = 0.95
    execution_mode: str = "taker"
    taker_depth_fraction: float = 0.5
    slippage_per_share: float = 0.0
    adverse_selection_per_share: float = 0.0
    model_version: str = "engine-b-v1"

    def __post_init__(self) -> None:
        minimum = _finite(self.min_remaining_seconds, "min_remaining_seconds")
        maximum = _finite(self.max_remaining_seconds, "max_remaining_seconds")
        absolute = _finite(
            self.absolute_min_remaining_seconds, "absolute_min_remaining_seconds")
        if minimum < 0.0 or maximum <= 0.0 or absolute < 0.0:
            raise ValueError("time gates must be non-negative")
        if not absolute < minimum <= maximum:
            raise ValueError("require absolute_min < min_remaining <= max_remaining")
        if _finite(self.min_abs_z, "min_abs_z") < 0.0:
            raise ValueError("min_abs_z must be non-negative")
        for name in (
            "min_edge", "max_spread", "min_top_depth", "slippage_per_share",
            "adverse_selection_per_share",
        ):
            if _finite(getattr(self, name), name) < 0.0:
                raise ValueError(f"{name} must be non-negative")
        for name in ("max_entry_price", "min_probability", "max_probability"):
            value = _finite(getattr(self, name), name)
            if value < 0.0 or value > 1.0:
                raise ValueError(f"{name} must be in [0, 1]")
        if self.min_probability >= self.max_probability:
            raise ValueError("min_probability must be below max_probability")
        if not isinstance(self.tail_mode, str) or self.tail_mode not in _TAIL_MODES:
            raise ValueError(f"tail_mode must be one of {sorted(_TAIL_MODES)}")
        if _finite(self.tail_volatility_multiplier,
                   "tail_volatility_multiplier") <= 0.0:
            raise ValueError("tail_volatility_multiplier must be positive")
        if _finite(self.student_t_df, "student_t_df") <= 0.0:
            raise ValueError("student_t_df must be positive")
        if isinstance(self.calibration_min_observations, bool) \
                or not isinstance(self.calibration_min_observations, int) \
                or self.calibration_min_observations < 1:
            raise ValueError("calibration_min_observations must be an integer >= 1")
        if self.calibration_confidence not in (0.90, 0.95):
            raise ValueError("calibration_confidence must be 0.90 or 0.95")
        if self.execution_mode not in ("maker", "taker"):
            raise ValueError("execution_mode must be maker or taker")
        fraction = _finite(self.taker_depth_fraction, "taker_depth_fraction")
        if not 0.0 < fraction <= 1.0:
            raise ValueError("taker_depth_fraction must be in (0, 1]")
        if not isinstance(self.model_version, str) or not self.model_version.strip():
            raise ValueError("model_version must be nonempty")


class EngineB:
    """Late-window sniper. Stateless except for the caller-supplied active order."""

    def __init__(self, config: EngineBConfig,
                 fee_schedule: FeeSchedule) -> None:
        if not isinstance(config, EngineBConfig):
            raise ValueError("config must be EngineBConfig")
        if not isinstance(fee_schedule, FeeSchedule):
            raise ValueError("fee_schedule must be FeeSchedule")
        if not fee_schedule.verified:
            raise ValueError("fee_schedule must be verified")
        self.config = config
        self.fee_schedule = fee_schedule

    def _tail_probability(self, probability: float, z: float | None) -> tuple[float, float | None, bool]:
        cfg = self.config
        if cfg.tail_mode == "gaussian":
            return probability, z, False
        if z is None:
            return probability, z, True
        if cfg.tail_mode == "volatility_multiplier":
            adjusted = z / cfg.tail_volatility_multiplier
            return normal_cdf(adjusted), adjusted, True
        return student_t_cdf(z, cfg.student_t_df), z, True

    def decide(
        self,
        snapshot: FeatureSnapshot,
        quotes: MarketQuotes,
        *,
        calibration: CalibrationGate | None,
        strike_agreement: bool | None = None,
        active_order: bool = False,
    ) -> Decision:
        if not isinstance(snapshot, FeatureSnapshot):
            raise ValueError("snapshot must be FeatureSnapshot")
        if not isinstance(quotes, MarketQuotes):
            raise ValueError("quotes must be MarketQuotes")
        if calibration is not None and not isinstance(calibration, CalibrationGate):
            raise ValueError("calibration must be CalibrationGate or None")
        if not isinstance(active_order, bool):
            raise ValueError("active_order must be boolean")
        cfg = self.config
        reasons: list[str] = []
        gates: dict[str, bool] = {}

        gates["data_valid"] = snapshot.data_valid
        if not snapshot.data_valid:
            reasons.extend(snapshot.critical_reasons or ("data_invalid",))
        proxy_input = snapshot.reference_role == "proxy_shadow"
        if proxy_input:
            if strike_agreement is True:
                gates["strike_agreement"] = True
                reasons.append("proxy_shadow_model_input")
            else:
                gates["strike_agreement"] = False
                reasons.append(
                    "spot_twap_strike_disagreement" if strike_agreement is False
                    else "strike_agreement_unavailable"
                )
        elif not snapshot.availability.get("settlement_reference_available", False):
            gates["settlement_reference"] = False
            reasons.append("settlement_reference_unavailable")
        else:
            gates["settlement_reference"] = True

        tau = snapshot.seconds_remaining
        time_ok = (
            cfg.min_remaining_seconds <= tau <= cfg.max_remaining_seconds
            and tau > cfg.absolute_min_remaining_seconds
        )
        gates["time_window"] = time_ok
        if not time_ok:
            if tau <= cfg.absolute_min_remaining_seconds:
                reasons.append("inside_final_five_seconds")
            if tau < cfg.min_remaining_seconds and tau > cfg.absolute_min_remaining_seconds:
                reasons.append("outside_time_window")
            if tau > cfg.max_remaining_seconds:
                reasons.append("outside_time_window")
        gates["no_conflicting_active_order"] = not active_order
        if active_order:
            reasons.append("conflicting_active_order")

        b1_probability = snapshot.b1_probability_up
        b1_z = snapshot.b1_z
        if b1_probability is None:
            reasons.append("b1_probability_unavailable")
            gates["b1_available"] = False
            probability, z_adjusted, tail_adjusted = 0.5, None, False
        else:
            gates["b1_available"] = True
            probability, z_adjusted, tail_adjusted = self._tail_probability(
                b1_probability, b1_z)
        z_ok = z_adjusted is not None and abs(z_adjusted) >= cfg.min_abs_z
        gates["z_gate"] = z_ok
        if not z_ok:
            reasons.append("abs_z_below_minimum")

        candidates: list[dict[str, Any]] = []
        for quote in (quotes.up, quotes.down):
            is_up = quote.token_id == quotes.up.token_id
            fair = probability if is_up else 1.0 - probability
            price = quote.ask
            fee = self.fee_schedule.fee_per_share(price, role="taker")
            spread = quote.ask - quote.bid
            depth_ok = quote.ask_size >= cfg.min_top_depth
            spread_ok = spread <= cfg.max_spread
            price_ok = price <= cfg.max_entry_price
            edge = fair - price - fee - cfg.slippage_per_share \
                - cfg.adverse_selection_per_share
            prob_ok = cfg.min_probability <= fair <= cfg.max_probability
            cal_ok = False
            cal_reason = "calibration_unavailable"
            if calibration is not None:
                lower = wilson_lower_bound(
                    calibration.wins, calibration.observations,
                    calibration.confidence,
                )
                if calibration.observations < cfg.calibration_min_observations:
                    cal_reason = "calibration_sample_too_small"
                elif lower is None:
                    cal_reason = "calibration_unavailable"
                elif lower <= price + fee:
                    cal_reason = "calibration_tail_gate_failed"
                else:
                    cal_ok = True
                    cal_reason = ""
            candidates.append({
                "quote": quote, "fair": fair, "price": price, "fee": fee,
                "edge": edge, "depth_ok": depth_ok, "spread_ok": spread_ok,
                "price_ok": price_ok, "prob_ok": prob_ok, "cal_ok": cal_ok,
                "cal_reason": cal_reason,
            })

        eligible = [
            c for c in candidates
            if c["depth_ok"] and c["spread_ok"] and c["price_ok"]
            and c["prob_ok"] and c["cal_ok"] and c["edge"] >= cfg.min_edge
            and z_ok and time_ok and not active_order and snapshot.data_valid
            and (not proxy_input or strike_agreement is True)
            and (proxy_input or snapshot.availability.get(
                "settlement_reference_available", False))
        ]
        if eligible:
            best = max(eligible, key=lambda c: (c["edge"], c["quote"].token_id))
            return Decision(
                timestamp=snapshot.as_of,
                engine="B",
                model_version=cfg.model_version,
                market_id=quotes.market_id,
                token_id=best["quote"].token_id,
                action="BUY",
                liquidity_role=cfg.execution_mode,
                probability_up=probability,
                fair_value=best["fair"],
                executable_price=best["price"],
                theoretical_edge=best["fair"] - best["price"],
                fee_per_share=best["fee"],
                slippage_per_share=cfg.slippage_per_share,
                adverse_selection_per_share=cfg.adverse_selection_per_share,
                execution_adjusted_edge=best["edge"],
                b1_probability=b1_probability,
                b1_z=b1_z,
                b1_z_adjusted=z_adjusted,
                tail_adjusted=tail_adjusted,
                gates=gates,
                reasons=tuple(dict.fromkeys(reasons)),
                assumptions=(
                    "queue_position_unobservable",
                    "latency_scenario_not_measured",
                    "maker_rebate_excluded",
                    "proxy_never_settles" if proxy_input else
                    "chainlink_settlement_reference",
                ),
            )

        for candidate in candidates:
            if not candidate["depth_ok"]:
                reasons.append("insufficient_depth")
            if not candidate["spread_ok"]:
                reasons.append("spread_too_wide")
            if not candidate["price_ok"]:
                reasons.append("entry_price_too_high")
            if not candidate["prob_ok"]:
                reasons.append("probability_outside_bounds")
            if candidate["cal_reason"]:
                reasons.append(candidate["cal_reason"])
            if candidate["edge"] < cfg.min_edge:
                reasons.append("no_execution_edge")
        action = "DATA_INVALID" if (
            not snapshot.data_valid
            or (proxy_input and strike_agreement is not True)
            or (not proxy_input and not snapshot.availability.get(
                "settlement_reference_available", False))
        ) else "NO_TRADE"
        return Decision(
            timestamp=snapshot.as_of,
            engine="B",
            model_version=cfg.model_version,
            market_id=quotes.market_id,
            token_id=None,
            action=action,
            liquidity_role=None,
            probability_up=probability if b1_probability is not None else None,
            fair_value=None,
            executable_price=None,
            theoretical_edge=None,
            fee_per_share=None,
            slippage_per_share=cfg.slippage_per_share,
            adverse_selection_per_share=cfg.adverse_selection_per_share,
            execution_adjusted_edge=None,
            b1_probability=b1_probability,
            b1_z=b1_z,
            b1_z_adjusted=z_adjusted,
            tail_adjusted=tail_adjusted,
            gates=gates,
            reasons=tuple(dict.fromkeys(reasons)),
            assumptions=(
                "queue_position_unobservable",
                "latency_scenario_not_measured",
                "maker_rebate_excluded",
                "proxy_never_settles" if proxy_input else
                "chainlink_settlement_reference",
            ),
        )


def load_engine_b_config(path: str | Path) -> EngineBConfig:
    return load_dataclass_config(path, EngineBConfig)
