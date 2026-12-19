"""Shared decision records and quote views for both paper engines.

Decision logs are append-only research records: every action, including
NO_TRADE and DATA_INVALID, carries machine-readable rejection reasons, the
gate results, and the model version.  No order is ever sent anywhere.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from .timeutil import format_utc

__all__ = [
    "TokenQuote", "MarketQuotes", "CalibrationGate", "wilson_lower_bound",
    "Decision",
]


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


@dataclass(frozen=True)
class TokenQuote:
    token_id: str
    bid: float
    ask: float
    bid_size: float = 0.0
    ask_size: float = 0.0

    def __post_init__(self) -> None:
        if not isinstance(self.token_id, str) or not self.token_id.strip():
            raise ValueError("token_id must be nonempty")
        bid = _finite(self.bid, "bid")
        ask = _finite(self.ask, "ask")
        if not 0.0 <= bid <= 1.0 or not 0.0 <= ask <= 1.0:
            raise ValueError("bid/ask must be in [0, 1]")
        if bid > ask:
            raise ValueError("bid must not exceed ask")
        for name in ("bid_size", "ask_size"):
            if _finite(getattr(self, name), name) < 0.0:
                raise ValueError(f"{name} must be non-negative")


@dataclass(frozen=True)
class MarketQuotes:
    market_id: str
    up: TokenQuote
    down: TokenQuote
    tick_size: float
    min_order_size: float

    def __post_init__(self) -> None:
        if not isinstance(self.market_id, str) or not self.market_id.strip():
            raise ValueError("market_id must be nonempty")
        if not isinstance(self.up, TokenQuote) or not isinstance(self.down, TokenQuote):
            raise ValueError("up/down must be TokenQuote")
        if self.up.token_id == self.down.token_id:
            raise ValueError("up/down token ids must differ")
        if _finite(self.tick_size, "tick_size") <= 0.0:
            raise ValueError("tick_size must be positive")
        if _finite(self.min_order_size, "min_order_size") <= 0.0:
            raise ValueError("min_order_size must be positive")


@dataclass(frozen=True)
class CalibrationGate:
    observations: int
    wins: int
    confidence: float = 0.95

    def __post_init__(self) -> None:
        if isinstance(self.observations, bool) or not isinstance(self.observations, int) \
                or self.observations < 0:
            raise ValueError("observations must be an integer >= 0")
        if isinstance(self.wins, bool) or not isinstance(self.wins, int) \
                or self.wins < 0 or self.wins > self.observations:
            raise ValueError("wins must be an integer in [0, observations]")
        if self.confidence not in (0.90, 0.95):
            raise ValueError("confidence must be 0.90 or 0.95")

    @property
    def empirical_win_rate(self) -> float | None:
        if self.observations == 0:
            return None
        return self.wins / self.observations

    def lower_bound(self) -> float | None:
        return wilson_lower_bound(self.wins, self.observations, self.confidence)


def _z_for_confidence(confidence: float) -> float:
    if confidence == 0.90:
        return 1.2815515655446004
    if confidence == 0.95:
        return 1.959963984540054
    raise ValueError("confidence must be 0.90 or 0.95")


def wilson_lower_bound(wins: int, observations: int, confidence: float = 0.95) -> float | None:
    if observations <= 0:
        return None
    if wins < 0 or wins > observations:
        raise ValueError("wins must be in [0, observations]")
    z = _z_for_confidence(confidence)
    n = float(observations)
    p = wins / n
    denominator = 1.0 + z * z / n
    centre = p + z * z / (2.0 * n)
    margin = z * math.sqrt(p * (1.0 - p) / n + z * z / (4.0 * n * n))
    return max(0.0, min(1.0, (centre - margin) / denominator))


@dataclass(frozen=True)
class Decision:
    timestamp: datetime
    engine: str
    model_version: str
    market_id: str
    token_id: str | None
    action: str
    liquidity_role: str | None
    probability_up: float | None
    fair_value: float | None
    executable_price: float | None
    theoretical_edge: float | None
    fee_per_share: float | None
    slippage_per_share: float
    adverse_selection_per_share: float
    execution_adjusted_edge: float | None
    b1_probability: float | None
    b1_z: float | None
    b1_z_adjusted: float | None
    tail_adjusted: bool
    gates: dict[str, bool]
    reasons: tuple[str, ...]
    assumptions: tuple[str, ...]
    model_step: str | None = None
    momentum_probability: float | None = None
    mean_reversion_probability: float | None = None
    meta_probability: float | None = None
    market_probability: float | None = None
    disagreement: float | None = None

    def __post_init__(self) -> None:
        if self.action not in ("BUY", "NO_TRADE", "DATA_INVALID", "RISK_BLOCKED"):
            raise ValueError("invalid action")
        if self.timestamp.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")

    @property
    def decision_id(self) -> str:
        payload = {
            "engine": self.engine,
            "model_version": self.model_version,
            "market_id": self.market_id,
            "token_id": self.token_id,
            "timestamp": format_utc(self.timestamp),
            "action": self.action,
            "probability_up": self.probability_up,
            "fair_value": self.fair_value,
            "executable_price": self.executable_price,
            "execution_adjusted_edge": self.execution_adjusted_edge,
        }
        text = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(text.encode("utf-8")).hexdigest()[:24]

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision_id": self.decision_id,
            "timestamp": format_utc(self.timestamp),
            "engine": self.engine,
            "model_version": self.model_version,
            "market_id": self.market_id,
            "token_id": self.token_id,
            "action": self.action,
            "liquidity_role": self.liquidity_role,
            "probability_up": self.probability_up,
            "fair_value": self.fair_value,
            "executable_price": self.executable_price,
            "theoretical_edge": self.theoretical_edge,
            "fee_per_share": self.fee_per_share,
            "slippage_per_share": self.slippage_per_share,
            "adverse_selection_per_share": self.adverse_selection_per_share,
            "execution_adjusted_edge": self.execution_adjusted_edge,
            "b1_probability": self.b1_probability,
            "b1_z": self.b1_z,
            "b1_z_adjusted": self.b1_z_adjusted,
            "tail_adjusted": self.tail_adjusted,
            "model_step": self.model_step,
            "momentum_probability": self.momentum_probability,
            "mean_reversion_probability": self.mean_reversion_probability,
            "meta_probability": self.meta_probability,
            "market_probability": self.market_probability,
            "disagreement": self.disagreement,
            "gates": dict(sorted(self.gates.items())),
            "rejection_reasons": list(self.reasons),
            "assumptions": list(self.assumptions),
        }
