"""Full-day training analysis: calibration, model selection, fills, sizing.

Paper-only research code.  No live order, wallet, signing, credential, or
authenticated endpoint exists here.
"""

from __future__ import annotations

import bisect
import json
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from .broker import BrokerConfig, PaperBroker, QueueModel, TakerRequest
from .decisions import (
    CalibrationGate,
    Decision,
    MarketQuotes,
    TokenQuote,
    wilson_lower_bound,
)
from .engine_a import ChronologicalLogistic, EngineA, EngineAConfig
from .engine_b import EngineB, EngineBConfig
from .evaluator import (
    Conditions,
    EngineRun,
    EvalFill,
    EvalPrediction,
    EvaluationConfig,
    evaluate_engines,
)
from .features import FeatureSnapshot
from .full_training import DayRecords, MarketWindow, SnapshotRecord
from .metadata import FeeSchedule, MarketMetadata, parse_market_metadata
from .sizing import OrderIntent, RiskConfig, build_sizing_report
from .timeutil import format_utc

__all__ = [
    "FULL_TRAINING_DATES", "ChronologicalSplit", "chronological_split",
    "PlattParams", "fit_platt", "apply_platt", "probability_metrics",
    "tail_bucket_summary", "raw_maker_fill_probability", "FillCalibration",
    "calibrate_fill_probability", "record_quotes", "simulate_maker_order",
    "simulate_taker_order", "maker_fill_calibration_rows",
]

FULL_TRAINING_DATES = (
    "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18", "2026-09-19",
)


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _sigmoid(value: float) -> float:
    if value >= 0.0:
        return 1.0 / (1.0 + math.exp(-value))
    exp = math.exp(value)
    return exp / (1.0 + exp)


def _clip(probability: float) -> float:
    return min(max(probability, 1e-9), 1.0 - 1e-9)


@dataclass(frozen=True)
class ChronologicalSplit:
    train: tuple[str, ...]
    validation: tuple[str, ...]
    test: tuple[str, ...]

    def to_dict(self) -> dict[str, list[str]]:
        return {
            "train": list(self.train),
            "validation": list(self.validation),
            "test": list(self.test),
        }


def chronological_split(dates: Sequence[str]) -> ChronologicalSplit:
    """60/20/20 chronological split over the five approved full days.

    Day boundaries are more than the 60-second settlement window apart, so
    overlapping outcome windows are purged by construction.  Only the five
    full-day training dates are accepted; 2026-11-28 stays CLOB-only and the
    holdout is never passed here.
    """
    if isinstance(dates, (str, bytes)) or not dates:
        raise ValueError("dates must be a nonempty sequence")
    ordered = tuple(dates)
    if len(set(ordered)) != len(ordered):
        raise ValueError("dates must be unique")
    if any(date not in FULL_TRAINING_DATES for date in ordered):
        raise ValueError("dates must be a subset of the full-day training dates")
    ordered = tuple(sorted(ordered))
    if len(ordered) < 5:
        raise ValueError(
            "at least five full-day training dates are required for a "
            "chronological 60/20/20 split"
        )
    n = len(ordered)
    train_count = max(1, int(round(n * 0.6)))
    validation_count = max(1, int(round(n * 0.2)))
    if train_count + validation_count >= n:
        validation_count = 1
        train_count = n - 2
    return ChronologicalSplit(
        ordered[:train_count],
        ordered[train_count:train_count + validation_count],
        ordered[train_count + validation_count:],
    )


@dataclass(frozen=True)
class PlattParams:
    slope: float
    intercept: float

    def to_dict(self) -> dict[str, float]:
        return {"slope": self.slope, "intercept": self.intercept}


def fit_platt(
    rows: Sequence[tuple[float, int]], *, l2: float = 1e-6,
    iterations: int = 100,
) -> PlattParams:
    """Damped Newton fit of ``P(y=1) = sigmoid(slope*x + intercept)``.

    The line search keeps the fit stable when logits are concentrated and
    labels are mixed; without it, IRLS can diverge to an absurd slope.
    """
    if not rows:
        raise ValueError("rows must be nonempty")
    regularization = _finite(l2, "l2")
    if regularization < 0.0:
        raise ValueError("l2 must be non-negative")
    data: list[tuple[float, float]] = []
    for x, label in rows:
        xv = _finite(x, "x")
        if isinstance(label, bool) or label not in (0, 1):
            raise ValueError("labels must be 0 or 1")
        data.append((xv, float(label)))
    base = min(max(sum(y for _, y in data) / len(data), 1e-6), 1.0 - 1e-6)
    slope = 0.0
    intercept = math.log(base / (1.0 - base))

    def loss(a: float, b: float) -> float:
        total = 0.0
        for x, y in data:
            value = a * x + b
            if value >= 0.0:
                total += (1.0 - y) * value + math.log1p(math.exp(-value))
            else:
                total += -y * value + math.log1p(math.exp(value))
        return total + 0.5 * regularization * (a * a + b * b)

    current_loss = loss(slope, intercept)
    for _ in range(iterations):
        g0 = g1 = h00 = h01 = h11 = 0.0
        for x, y in data:
            p = _sigmoid(slope * x + intercept)
            weight = max(p * (1.0 - p), 1e-12)
            error = y - p
            g0 += error * x
            g1 += error
            h00 += weight * x * x
            h01 += weight * x
            h11 += weight
        g0 -= regularization * slope
        g1 -= regularization * intercept
        h00 += regularization
        h11 += regularization
        determinant = h00 * h11 - h01 * h01
        if abs(determinant) < 1e-18:
            break
        delta_slope = (g0 * h11 - g1 * h01) / determinant
        delta_intercept = (h00 * g1 - h01 * g0) / determinant
        step = 1.0
        accepted = False
        for _ in range(40):
            candidate_slope = slope + step * delta_slope
            candidate_intercept = intercept + step * delta_intercept
            candidate_loss = loss(candidate_slope, candidate_intercept)
            if candidate_loss <= current_loss - 1e-12:
                slope = candidate_slope
                intercept = candidate_intercept
                current_loss = candidate_loss
                accepted = True
                break
            step *= 0.5
        if not accepted:
            break
        if abs(step * delta_slope) + abs(step * delta_intercept) < 1e-10:
            break
    return PlattParams(slope, intercept)

def apply_platt(params: PlattParams, x: float) -> float:
    if not isinstance(params, PlattParams):
        raise ValueError("params must be PlattParams")
    return _clip(_sigmoid(params.slope * _finite(x, "x") + params.intercept))


def probability_metrics(
    probabilities: Sequence[float], outcomes: Sequence[int], *, bins: int = 10,
) -> dict[str, Any]:
    values = list(probabilities)
    labels = list(outcomes)
    if not values or len(values) != len(labels):
        raise ValueError("probabilities and outcomes must be nonempty and equal length")
    if isinstance(bins, bool) or not isinstance(bins, int) or bins < 1:
        raise ValueError("bins must be a positive integer")
    brier = log_loss = 0.0
    bucket_entries: dict[int, list[tuple[float, int]]] = {}
    for probability, label in zip(values, labels):
        p = _finite(probability, "probability")
        if p < 0.0 or p > 1.0:
            raise ValueError("probabilities must be in [0, 1]")
        if isinstance(label, bool) or label not in (0, 1):
            raise ValueError("outcomes must be 0 or 1")
        clipped = _clip(p)
        brier += (p - label) ** 2
        log_loss -= (
            label * math.log(clipped) + (1 - label) * math.log(1.0 - clipped)
        )
        index = min(int(p * bins), bins - 1)
        bucket_entries.setdefault(index, []).append((p, label))
    count = len(values)
    ece = 0.0
    reliability = []
    for index in sorted(bucket_entries):
        entries = bucket_entries[index]
        mean_p = sum(p for p, _ in entries) / len(entries)
        mean_y = sum(y for _, y in entries) / len(entries)
        ece += len(entries) / count * abs(mean_p - mean_y)
        reliability.append({
            "bucket": index,
            "count": len(entries),
            "mean_probability": mean_p,
            "empirical_win_rate": mean_y,
        })
    return {
        "count": count,
        "brier_score": brier / count,
        "log_loss": log_loss / count,
        "expected_calibration_error": ece,
        "reliability": reliability,
    }


def tail_bucket_summary(
    probabilities: Sequence[float], outcomes: Sequence[int], *,
    bin_count: int = 5, confidence: float = 0.95,
) -> list[dict[str, Any]]:
    if isinstance(bin_count, bool) or not isinstance(bin_count, int) \
            or bin_count < 1:
        raise ValueError("bin_count must be a positive integer")
    buckets: dict[int, list[tuple[float, int]]] = {}
    for p, y in zip(probabilities, outcomes):
        value = _finite(p, "probability")
        if value < 0.0 or value > 1.0:
            raise ValueError("probabilities must be in [0, 1]")
        if isinstance(y, bool) or y not in (0, 1):
            raise ValueError("outcomes must be 0 or 1")
        index = min(int(value * bin_count), bin_count - 1)
        buckets.setdefault(index, []).append((value, y))
    out = []
    for index in sorted(buckets):
        entries = buckets[index]
        wins = sum(y for _, y in entries)
        empirical = wins / len(entries)
        lower = wilson_lower_bound(wins, len(entries), confidence)
        out.append({
            "bucket": index,
            "bucket_range": [index / bin_count, (index + 1) / bin_count],
            "count": len(entries),
            "mean_probability": sum(p for p, _ in entries) / len(entries),
            "empirical_win_rate": empirical,
            "wilson_lower": lower if lower is not None else 0.0,
        })
    return out


def raw_maker_fill_probability(
    *,
    recent_trade_volume: float,
    queue_ahead: float,
    min_order_size: float,
    horizon_seconds: float,
    observation_seconds: float,
) -> float:
    """Causal maker fill proxy from *past* volume and current queue ahead.

    ``expected_volume = past_volume * horizon / observation``.  The exponential
    survival form ``1 - exp(-expected/(queue+minimum))`` is a hypothesis, not a
    measured probability; it is Platt-calibrated out of sample before any gate
    uses it.
    """
    volume = _finite(recent_trade_volume, "recent_trade_volume")
    queue = _finite(queue_ahead, "queue_ahead")
    minimum = _finite(min_order_size, "min_order_size")
    horizon = _finite(horizon_seconds, "horizon_seconds")
    observation = _finite(observation_seconds, "observation_seconds")
    if volume < 0.0 or queue < 0.0:
        raise ValueError("volume and queue must be non-negative")
    if minimum <= 0.0 or horizon <= 0.0 or observation <= 0.0:
        raise ValueError("sizes and horizons must be positive")
    expected = volume * horizon / observation
    if expected <= 0.0:
        return 0.0
    probability = 1.0 - math.exp(-expected / (queue + minimum))
    return min(max(probability, 0.0), 1.0)


@dataclass(frozen=True)
class FillCalibration:
    params: PlattParams | None
    raw_brier: float | None
    calibrated_brier: float | None
    count: int

    def predict(self, raw_probability: float) -> float:
        p = _finite(raw_probability, "raw_probability")
        if p < 0.0 or p > 1.0:
            raise ValueError("raw_probability must be in [0, 1]")
        if self.params is None:
            return p
        x = math.log(_clip(p) / (1.0 - _clip(p)))
        return apply_platt(self.params, x)


def calibrate_fill_probability(
    rows: Sequence[tuple[float, int]],
) -> FillCalibration:
    if not rows:
        raise ValueError("rows must be nonempty")
    logits: list[tuple[float, int]] = []
    for raw, label in rows:
        p = _finite(raw, "raw_probability")
        if p < 0.0 or p > 1.0:
            raise ValueError("raw probabilities must be in [0, 1]")
        if isinstance(label, bool) or label not in (0, 1):
            raise ValueError("labels must be 0 or 1")
        logits.append((math.log(_clip(p) / (1.0 - _clip(p))), label))
    params = fit_platt(logits)
    raw_brier = sum((p - y) ** 2 for p, y in rows) / len(rows)
    calibrated_brier = sum(
        (apply_platt(params, x) - y) ** 2 for x, y in logits
    ) / len(logits)
    if calibrated_brier > raw_brier:
        params = PlattParams(1.0, 0.0)
        calibrated_brier = raw_brier
    return FillCalibration(params, raw_brier, calibrated_brier, len(rows))


def record_quotes(record: SnapshotRecord) -> MarketQuotes:
    market = record.market
    return MarketQuotes(
        market_id=market.condition_id,
        up=TokenQuote(
            market.up_token_id, record.up_book.best_bid,
            record.up_book.best_ask, record.up_book.bid_size,
            record.up_book.ask_size,
        ),
        down=TokenQuote(
            market.down_token_id, record.down_book.best_bid,
            record.down_book.best_ask, record.down_book.bid_size,
            record.down_book.ask_size,
        ),
        tick_size=market.tick_size,
        min_order_size=market.min_order_size,
    )


def _round_tick(price: float, tick: float) -> float:
    units = price / tick
    return max(0.0, min(1.0, math.floor(units + 1e-9) * tick))


def _token_book(record: SnapshotRecord, token_id: str):
    if token_id == record.market.up_token_id:
        return record.up_book
    if token_id == record.market.down_token_id:
        return record.down_book
    raise ValueError("token is not in this market")


def _token_won(record: SnapshotRecord, token_id: str) -> bool:
    if token_id == record.market.up_token_id:
        return record.market.outcome == "up"
    if token_id == record.market.down_token_id:
        return record.market.outcome == "down"
    raise ValueError("token is not in this market")


def _mid_at(record: SnapshotRecord, token_id: str,
            offset_seconds: float) -> float | None:
    series = record.mid_series.get(token_id, ())
    if not series:
        return None
    offsets = [item[0] for item in series]
    index = bisect.bisect_left(offsets, offset_seconds)
    if index < len(series) and abs(series[index][0] - offset_seconds) < 1e-9:
        return series[index][1]
    if index == 0 or index >= len(series):
        return None
    left, right = series[index - 1], series[index]
    if left[1] is None or right[1] is None or right[0] <= left[0]:
        return None
    weight = (offset_seconds - left[0]) / (right[0] - left[0])
    return left[1] + weight * (right[1] - left[1])


def _aggressor(record: SnapshotRecord, token_id: str, price: float,
               explicit: str | None) -> str:
    if explicit in ("BUY", "SELL"):
        return explicit
    book = _token_book(record, token_id)
    if book.best_ask is not None and price >= book.best_ask:
        return "BUY"
    if book.best_bid is not None and price <= book.best_bid:
        return "SELL"
    mid = book.midpoint
    if mid is not None:
        return "BUY" if price >= mid else "SELL"
    return "BUY"


def _maker_markouts(
    broker: PaperBroker, record: SnapshotRecord, token_id: str,
) -> dict[str, float]:
    weighted: dict[str, float] = {}
    totals: dict[str, float] = {}
    payout = 1.0 if _token_won(record, token_id) else 0.0
    for fill in broker.fills:
        offset = (fill.timestamp - record.target).total_seconds()
        for horizon in (1, 5, 30):
            reference = _mid_at(record, token_id, offset + horizon)
            if reference is not None:
                broker.record_markout(fill.fill_id, f"+{horizon}s", reference)
        broker.record_markout(fill.fill_id, "settlement", payout)
        for horizon, value in fill.markouts.items():
            weighted[horizon] = weighted.get(horizon, 0.0) + value * fill.shares
            totals[horizon] = totals.get(horizon, 0.0) + fill.shares
    return {
        horizon: weighted[horizon] / totals[horizon]
        for horizon in weighted if totals[horizon] > 0
    }


def maker_fill_calibration_rows(
    records: Sequence[SnapshotRecord],
    broker_config: BrokerConfig,
    *,
    maker_margin: float = 0.01,
    quantity: float | None = None,
) -> list[tuple[float, int]]:
    """Causal raw fill probabilities and observed maker-fill labels."""
    rows: list[tuple[float, int]] = []
    for record in records:
        book = record.up_book
        if not book.two_sided:
            continue
        limit = _round_tick(
            max(book.best_bid - maker_margin, record.market.tick_size),
            record.market.tick_size,
        )
        size = quantity if quantity is not None else record.market.min_order_size
        try:
            simulation = simulate_maker_order(
                record, record.market.up_token_id, limit, size,
                broker_config, engine="calibration",
            )
        except ValueError:
            continue
        raw = raw_maker_fill_probability(
            recent_trade_volume=(
                record.feature.aggressive_buy_volume
                + record.feature.aggressive_sell_volume
            ),
            queue_ahead=simulation["queue_ahead"],
            min_order_size=record.market.min_order_size,
            horizon_seconds=broker_config.max_order_lifetime_seconds,
            observation_seconds=60.0,
        )
        rows.append((raw, 1 if simulation["filled"] else 0))
    return rows


def simulate_maker_order(
    record: SnapshotRecord,
    token_id: str,
    limit_price: float,
    quantity: float,
    broker_config: BrokerConfig,
    *,
    engine: str = "A",
) -> dict[str, Any]:
    market = record.market
    book = _token_book(record, token_id)
    if not book.two_sided:
        raise ValueError("maker simulation requires a two-sided book")
    broker = PaperBroker(
        engine=engine, config=broker_config,
        fee_schedule=market.fee_schedule, model_version="full-day-paper",
    )
    order = broker.submit_maker(
        market_id=market.condition_id, token_id=token_id, side="BUY",
        limit_price=limit_price, quantity=quantity, created_at=record.target,
        best_bid=book.best_bid, best_ask=book.best_ask,
        displayed_size_at_limit=book.bid_size,
    )
    if order.status == "REJECTED":
        return {
            "filled": False, "fill_count": 0, "shares": 0.0, "fee_usd": 0.0,
            "limit_price": limit_price, "queue_ahead": 0.0,
            "fill_offset_seconds": None, "markouts": {}, "pnl_usd": 0.0,
            "status": "REJECTED", "reasons": list(order.reasons),
        }
    for tick in record.trades_after:
        if tick.token_id != token_id:
            continue
        at = record.target + timedelta(seconds=tick.offset_seconds)
        aggressor = _aggressor(record, token_id, tick.price, tick.side)
        broker.observe_trade(
            at, price=tick.price, size=tick.size, aggressor=aggressor,
            trade_through=(
                tick.price < limit_price if order.side == "BUY"
                else tick.price > limit_price
            ),
        )
    broker.expire_orders(
        record.target + timedelta(seconds=broker_config.max_order_lifetime_seconds)
    )
    fills = list(broker.fills)
    if not fills:
        return {
            "filled": False, "fill_count": 0, "shares": 0.0, "fee_usd": 0.0,
            "limit_price": limit_price, "queue_ahead": order.queue_ahead,
            "fill_offset_seconds": None, "markouts": {}, "pnl_usd": 0.0,
            "status": order.status, "reasons": list(order.reasons),
        }
    markouts = _maker_markouts(broker, record, token_id)
    payout = 1.0 if _token_won(record, token_id) else 0.0
    settlement = broker.settle(
        token_id=token_id, outcome=market.outcome, at=market.close_timestamp,
        payout_per_share=payout,
    )
    shares = sum(fill.shares for fill in fills)
    return {
        "filled": True,
        "fill_count": len(fills),
        "shares": shares,
        "fee_usd": sum(fill.fee_usd for fill in fills),
        "limit_price": limit_price,
        "queue_ahead": order.queue_ahead,
        "fill_offset_seconds": (
            fills[0].timestamp - record.target
        ).total_seconds(),
        "markouts": markouts,
        "pnl_usd": settlement.realized_pnl_usd,
        "status": order.status,
        "reasons": list(order.reasons),
    }


def simulate_taker_order(
    record: SnapshotRecord,
    token_id: str,
    quantity: float,
    broker_config: BrokerConfig,
    *,
    max_top_fraction: float = 0.5,
    engine: str = "B",
) -> dict[str, Any]:
    market = record.market
    book = _token_book(record, token_id)
    if not book.two_sided:
        raise ValueError("taker simulation requires a two-sided book")
    broker = PaperBroker(
        engine=engine, config=broker_config,
        fee_schedule=market.fee_schedule, model_version="full-day-paper",
    )
    request = TakerRequest(
        market_id=market.condition_id, token_id=token_id, side="BUY",
        shares=quantity, max_top_fraction=max_top_fraction,
    )
    result = broker.execute_taker(
        request, asks=book.asks, bids=book.bids,
        max_shares=quantity, at=record.target,
    )
    if not result.executable or not broker.fills:
        return {
            "filled": False, "fill_count": 0, "shares": 0.0,
            "fee_usd": result.fee_usd, "average_price": result.average_price,
            "markouts": {}, "pnl_usd": 0.0,
            "reasons": list(result.reasons),
        }
    fill = broker.fills[-1]
    for horizon in (1, 5, 30):
        reference = _mid_at(record, token_id, horizon)
        if reference is not None:
            broker.record_markout(fill.fill_id, f"+{horizon}s", reference)
    payout = 1.0 if _token_won(record, token_id) else 0.0
    broker.record_markout(fill.fill_id, "settlement", payout)
    settlement = broker.settle(
        token_id=token_id, outcome=market.outcome, at=market.close_timestamp,
        payout_per_share=payout,
    )
    return {
        "filled": True,
        "fill_count": 1,
        "shares": fill.shares,
        "fee_usd": fill.fee_usd,
        "average_price": result.average_price,
        "markouts": dict(fill.markouts),
        "pnl_usd": settlement.realized_pnl_usd,
        "reasons": list(result.reasons),
    }
