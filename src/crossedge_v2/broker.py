"""Independent paper broker instances (Phase 3/5).

Paper-only by construction: this module has no network, signing, wallet,
credential, or live-order path.  Each engine owns its own broker instance, so
orders, queue state, fills, inventory, and cash never leak between engines.

Fill models
-----------
``optimistic``
    Diagnostic only: a single price touch fills the remaining order.  It is
    deliberately unrealistic and must never be the primary reported model.
``base``
    Queue-ahead is estimated from displayed size at the limit.  Eligible
    traded volume must first consume the queue ahead.
``conservative`` (primary)
    Queue-ahead plus cancellation uncertainty.  A single price touch is never
    a fill: volume must trade through the limit (or the order must be shown a
    trade-through flag), then consume queue ahead and the order.

Queue position is fundamentally unobservable from public data, so every
queue-dependent fill is marked ``queue_uncertain`` and reports are required
to say so.  Maker rebates are excluded from the base case.
"""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Iterable, Mapping, Sequence

from .metadata import FeeSchedule, MetadataError
from .timeutil import format_utc, parse_utc
from .validated_config import load_dataclass_config

__all__ = [
    "QueueModel", "BrokerConfig", "PaperOrder", "BrokerFill",
    "SettlementPnl", "TakerRequest", "TakerExecution", "walk_taker_book",
    "PaperBroker", "load_broker_config",
]


class QueueModel(str, Enum):
    OPTIMISTIC = "optimistic"
    BASE = "base"
    CONSERVATIVE = "conservative"


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _positive(value: Any, name: str) -> float:
    number = _finite(value, name)
    if number <= 0.0:
        raise ValueError(f"{name} must be positive")
    return number


def _aware(value: Any, name: str) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError(f"{name} must be a timezone-aware datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware UTC")
    return value.astimezone(timezone.utc)


@dataclass(frozen=True)
class BrokerConfig:
    latency_ms: float = 500.0
    queue_model: QueueModel = QueueModel.CONSERVATIVE
    queue_fraction: float = 1.0
    cancellation_uncertainty_shares: float = 0.0
    maker_fee_per_share: float = 0.0
    min_order_size: float = 5.0
    tick_size: float = 0.01
    max_order_lifetime_seconds: float = 60.0
    max_active_orders_per_market: int = 2
    max_exposure_usd: float = 2.0
    enforce_exposure_limit: bool = False
    schema_version: int = 1
    config_version: str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.schema_version, bool) or self.schema_version != 1:
            raise ValueError("unsupported broker config schema_version")
        _finite(self.latency_ms, "latency_ms")
        if float(self.latency_ms) < 0.0:
            raise ValueError("latency_ms must be non-negative")
        if not isinstance(self.queue_model, QueueModel):
            object.__setattr__(self, "queue_model", QueueModel(self.queue_model))
        _positive(self.queue_fraction, "queue_fraction")
        _finite(self.cancellation_uncertainty_shares,
                "cancellation_uncertainty_shares")
        if float(self.cancellation_uncertainty_shares) < 0.0:
            raise ValueError("cancellation_uncertainty_shares must be non-negative")
        _finite(self.maker_fee_per_share, "maker_fee_per_share")
        if float(self.maker_fee_per_share) < 0.0:
            raise ValueError("maker_fee_per_share must be non-negative")
        _positive(self.min_order_size, "min_order_size")
        _positive(self.tick_size, "tick_size")
        _positive(self.max_order_lifetime_seconds, "max_order_lifetime_seconds")
        if isinstance(self.max_active_orders_per_market, bool) \
                or not isinstance(self.max_active_orders_per_market, int) \
                or self.max_active_orders_per_market < 1:
            raise ValueError("max_active_orders_per_market must be an integer >= 1")
        _positive(self.max_exposure_usd, "max_exposure_usd")
        if not isinstance(self.enforce_exposure_limit, bool):
            raise ValueError("enforce_exposure_limit must be boolean")
        if self.config_version is not None and (
            not isinstance(self.config_version, str)
            or not self.config_version.strip()
        ):
            raise ValueError("config_version must be nonempty")


@dataclass
class PaperOrder:
    order_id: str
    engine: str
    market_id: str
    token_id: str
    side: str
    limit_price: float
    quantity: float
    created_at: datetime
    arrival_at: datetime
    queue_ahead: float
    queue_uncertain: bool
    fill_model: str
    model_version: str
    latency_ms: float
    displayed_size_at_limit: float
    status: str = "OPEN"
    filled_quantity: float = 0.0
    cancel_time: datetime | None = None
    cancel_reason: str | None = None
    repricing_history: list[dict[str, Any]] = field(default_factory=list)
    execution_assumptions: tuple[str, ...] = ()
    reasons: tuple[str, ...] = ()

    @property
    def remaining_quantity(self) -> float:
        return max(self.quantity - self.filled_quantity, 0.0)

    @property
    def fill_quantity(self) -> float:
        return self.filled_quantity

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "engine": self.engine,
            "market_id": self.market_id,
            "token_id": self.token_id,
            "side": self.side,
            "limit_price": self.limit_price,
            "quantity": self.quantity,
            "created_at": format_utc(self.created_at),
            "arrival_at": format_utc(self.arrival_at),
            "latency_ms": self.latency_ms,
            "displayed_size_at_limit": self.displayed_size_at_limit,
            "queue_ahead": self.queue_ahead,
            "queue_uncertain": self.queue_uncertain,
            "fill_model": self.fill_model,
            "fill_quantity": self.filled_quantity,
            "remaining_quantity": self.remaining_quantity,
            "status": self.status,
            "cancel_time": format_utc(self.cancel_time) if self.cancel_time else None,
            "cancel_reason": self.cancel_reason,
            "repricing_history": list(self.repricing_history),
            "execution_assumptions": list(self.execution_assumptions),
            "reasons": list(self.reasons),
            "model_version": self.model_version,
        }


@dataclass
class BrokerFill:
    fill_id: str
    order_id: str
    engine: str
    market_id: str
    token_id: str
    side: str
    price: float
    shares: float
    fee_usd: float
    timestamp: datetime
    liquidity_role: str = "maker"
    markouts: dict[str, float] = field(default_factory=dict)
    adverse_selection: bool = False
    markout_status: str = "pending"

    @property
    def notional_usd(self) -> float:
        return self.price * self.shares

    def to_dict(self) -> dict[str, Any]:
        return {
            "fill_id": self.fill_id,
            "order_id": self.order_id,
            "engine": self.engine,
            "market_id": self.market_id,
            "token_id": self.token_id,
            "side": self.side,
            "price": self.price,
            "shares": self.shares,
            "notional_usd": self.notional_usd,
            "fee_usd": self.fee_usd,
            "timestamp": format_utc(self.timestamp),
            "liquidity_role": self.liquidity_role,
            "markouts": dict(self.markouts),
            "adverse_selection": self.adverse_selection,
            "markout_status": self.markout_status,
        }


@dataclass(frozen=True)
class SettlementPnl:
    token_id: str
    shares: float
    payout_usd: float
    cost_basis_usd: float
    realized_pnl_usd: float
    at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "token_id": self.token_id,
            "shares": self.shares,
            "payout_usd": self.payout_usd,
            "cost_basis_usd": self.cost_basis_usd,
            "realized_pnl_usd": self.realized_pnl_usd,
            "at": format_utc(self.at),
        }


@dataclass(frozen=True)
class TakerRequest:
    market_id: str
    token_id: str
    side: str
    shares: float
    max_top_fraction: float = 0.5

    def __post_init__(self) -> None:
        for name in ("market_id", "token_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be nonempty")
        if self.side not in ("BUY", "SELL"):
            raise ValueError("side must be BUY or SELL")
        _positive(self.shares, "shares")
        fraction = _finite(self.max_top_fraction, "max_top_fraction")
        if not 0.0 < fraction <= 1.0:
            raise ValueError("max_top_fraction must be in (0, 1]")


@dataclass(frozen=True)
class TakerExecution:
    executable: bool
    filled_shares: float
    average_price: float | None
    notional_usd: float
    fee_usd: float
    effective_price: float | None
    top_level_cap: float
    fee_rate: float | None
    levels: tuple[tuple[float, float], ...]
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "executable": self.executable,
            "filled_shares": self.filled_shares,
            "average_price": self.average_price,
            "notional_usd": self.notional_usd,
            "fee_usd": self.fee_usd,
            "effective_price": self.effective_price,
            "top_level_cap": self.top_level_cap,
            "fee_rate": self.fee_rate,
            "levels": [list(level) for level in self.levels],
            "reasons": list(self.reasons),
        }


def _levels(levels: Iterable[tuple[float, float]], name: str,
            *, descending: bool = False) -> list[tuple[float, float]]:
    parsed: list[tuple[float, float]] = []
    for level in levels:
        if not isinstance(level, (tuple, list)) or len(level) != 2:
            raise ValueError(f"{name} levels must be (price, size) pairs")
        price = _finite(level[0], f"{name} price")
        size = _finite(level[1], f"{name} size")
        if price < 0.0 or price > 1.0:
            raise ValueError(f"{name} price must be in [0, 1]")
        if size < 0.0:
            raise ValueError(f"{name} size must be non-negative")
        if size > 0.0:
            parsed.append((price, size))
    parsed.sort(key=lambda item: item[0], reverse=descending)
    return parsed


def walk_taker_book(
    levels: Iterable[tuple[float, float]],
    *,
    shares: float,
    max_top_fraction: float,
    fee_schedule: FeeSchedule,
    min_order_size: float,
    max_shares: float | None = None,
) -> TakerExecution:
    """Walk visible depth honestly, capping only the top level by a fraction."""
    if not isinstance(fee_schedule, FeeSchedule):
        raise ValueError("fee_schedule must be FeeSchedule")
    if not fee_schedule.verified:
        raise MetadataError("fee schedule is unverified")
    requested = _positive(shares, "shares")
    fraction = _finite(max_top_fraction, "max_top_fraction")
    if not 0.0 < fraction <= 1.0:
        raise ValueError("max_top_fraction must be in (0, 1]")
    minimum = _positive(min_order_size, "min_order_size")
    cap = requested if max_shares is None else min(requested,
                                                   _positive(max_shares, "max_shares"))
    book = _levels(levels, "book")
    if not book:
        return TakerExecution(False, 0.0, None, 0.0, 0.0, None, 0.0,
                              fee_schedule.rate, (), ("empty_book",))
    top_cap = book[0][1] * fraction
    remaining = cap
    filled = 0.0
    notional = 0.0
    fee_total = 0.0
    used: list[tuple[float, float]] = []
    for index, (price, size) in enumerate(book):
        available = top_cap if index == 0 else size
        take = min(available, remaining)
        if take <= 0.0:
            continue
        fee = fee_schedule.fee_for_shares(take, price, role="taker")
        used.append((price, take))
        filled += take
        notional += take * price
        fee_total += fee
        remaining -= take
        if remaining <= 1e-12:
            break
    reasons: list[str] = []
    if cap < minimum:
        reasons.append("below_min_order_size")
    if filled < minimum:
        reasons.append("insufficient_depth")
    executable = not reasons and filled > 0.0
    average = notional / filled if filled > 0.0 else None
    effective = ((notional + fee_total) / filled) if filled > 0.0 else None
    return TakerExecution(
        executable=executable,
        filled_shares=filled,
        average_price=average,
        notional_usd=notional,
        fee_usd=fee_total,
        effective_price=effective,
        top_level_cap=top_cap,
        fee_rate=fee_schedule.rate,
        levels=tuple(used),
        reasons=tuple(reasons),
    )


class PaperBroker:
    """One isolated paper broker instance owned by exactly one engine."""

    def __init__(
        self,
        *,
        engine: str,
        config: BrokerConfig,
        fee_schedule: FeeSchedule,
        model_version: str = "paper-broker-v1",
    ) -> None:
        if not isinstance(engine, str) or not engine.strip():
            raise ValueError("engine must be nonempty")
        if not isinstance(config, BrokerConfig):
            raise ValueError("config must be BrokerConfig")
        if not isinstance(fee_schedule, FeeSchedule):
            raise ValueError("fee_schedule must be FeeSchedule")
        if not isinstance(model_version, str) or not model_version.strip():
            raise ValueError("model_version must be nonempty")
        self.engine = engine.strip()
        self.config = config
        self.fee_schedule = fee_schedule
        self.model_version = model_version.strip()
        self._orders: list[PaperOrder] = []
        self._fills: list[BrokerFill] = []
        self._positions: dict[str, float] = {}
        self._cost_basis: dict[str, float] = {}
        self._cash = 0.0
        self._order_counter = 0
        self._fill_counter = 0

    # -- views ---------------------------------------------------------
    @property
    def active_orders(self) -> tuple[PaperOrder, ...]:
        return tuple(
            order for order in self._orders
            if order.status in ("OPEN", "PARTIAL")
        )

    @property
    def fills(self) -> tuple[BrokerFill, ...]:
        return tuple(self._fills)

    @property
    def cash_usd(self) -> float:
        return self._cash

    def position(self, token_id: str) -> float:
        return self._positions.get(token_id, 0.0)

    def cost_basis(self, token_id: str) -> float:
        return self._cost_basis.get(token_id, 0.0)

    # -- internals -----------------------------------------------------
    def _next_order_id(self) -> str:
        self._order_counter += 1
        return f"{self.engine}-{self._order_counter:06d}"

    def _next_fill_id(self) -> str:
        self._fill_counter += 1
        return f"{self.engine}-fill-{self._fill_counter:06d}"

    def _assumptions(self) -> tuple[str, ...]:
        items = [
            "queue_position_unobservable",
            f"latency_scenario_{self.config.latency_ms:g}ms",
            "maker_rebate_excluded",
        ]
        if self.config.queue_model is QueueModel.OPTIMISTIC:
            items.append("optimistic_diagnostic_only")
        else:
            items.append("single_price_touch_is_not_a_fill")
        return tuple(items)

    def _queue_ahead(self, displayed_size: float) -> float:
        displayed = _finite(displayed_size, "displayed_size_at_limit")
        if displayed < 0.0:
            raise ValueError("displayed_size_at_limit must be non-negative")
        if self.config.queue_model is QueueModel.OPTIMISTIC:
            return 0.0
        queue = displayed * self.config.queue_fraction
        if self.config.queue_model is QueueModel.CONSERVATIVE:
            queue += self.config.cancellation_uncertainty_shares
        return queue

    def _maker_fee(self, shares: float, price: float) -> float:
        if self.config.maker_fee_per_share > 0.0:
            return self.config.maker_fee_per_share * shares
        if self.fee_schedule.taker_only is True:
            return 0.0
        raise MetadataError("maker_fee_unverified_for_non_taker_only_schedule")

    def _reject(self, *, market_id: str, token_id: str, side: str,
                limit_price: float, quantity: float, created_at: datetime,
                reasons: Iterable[str]) -> PaperOrder:
        return PaperOrder(
            order_id=self._next_order_id(),
            engine=self.engine,
            market_id=market_id,
            token_id=token_id,
            side=side,
            limit_price=limit_price,
            quantity=quantity,
            created_at=created_at,
            arrival_at=created_at,
            queue_ahead=0.0,
            queue_uncertain=True,
            fill_model=self.config.queue_model.value,
            model_version=self.model_version,
            latency_ms=self.config.latency_ms,
            displayed_size_at_limit=0.0,
            status="REJECTED",
            reasons=tuple(dict.fromkeys(reasons)),
            execution_assumptions=self._assumptions(),
        )

    def _exposure(self) -> float:
        return sum(
            order.remaining_quantity * order.limit_price for order in self.active_orders
        )

    def submit_maker(
        self,
        *,
        market_id: str,
        token_id: str,
        side: str,
        limit_price: float,
        quantity: float,
        created_at: Any,
        best_bid: float | None,
        best_ask: float | None,
        displayed_size_at_limit: float,
    ) -> PaperOrder:
        for name, value in (("market_id", market_id), ("token_id", token_id)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be nonempty")
        side_u = side.upper() if isinstance(side, str) else side
        if side_u not in ("BUY", "SELL"):
            raise ValueError("side must be BUY or SELL")
        price = _finite(limit_price, "limit_price")
        if price < 0.0 or price > 1.0:
            raise ValueError("limit_price must be in [0, 1]")
        size = _positive(quantity, "quantity")
        created = _aware(created_at, "created_at")
        displayed = _finite(displayed_size_at_limit, "displayed_size_at_limit")
        if displayed < 0.0:
            raise ValueError("displayed_size_at_limit must be non-negative")
        for name, value in (("best_bid", best_bid), ("best_ask", best_ask)):
            if value is not None:
                book_value = _finite(value, name)
                if book_value < 0.0 or book_value > 1.0:
                    raise ValueError(f"{name} must be in [0, 1]")
        if best_bid is not None and best_ask is not None and best_bid > best_ask:
            raise ValueError("best_bid must not exceed best_ask")

        reasons: list[str] = []
        units = price / self.config.tick_size
        if abs(units - round(units)) > 1e-9:
            reasons.append("price_not_on_tick")
        if size < self.config.min_order_size:
            reasons.append("below_min_order_size")
        if side_u == "BUY" and best_ask is not None and price >= best_ask:
            reasons.append("post_only_would_cross")
        if side_u == "SELL" and best_bid is not None and price <= best_bid:
            reasons.append("post_only_would_cross")
        same_market = [
            order for order in self.active_orders if order.market_id == market_id
        ]
        if len(same_market) >= self.config.max_active_orders_per_market:
            reasons.append("max_active_orders_per_market")
        if self.config.enforce_exposure_limit and (
            self._exposure() + size * price > self.config.max_exposure_usd + 1e-12
        ):
            reasons.append("max_exposure_exceeded")
        if reasons:
            return self._reject(
                market_id=market_id, token_id=token_id, side=side_u,
                limit_price=price, quantity=size, created_at=created,
                reasons=reasons,
            )

        order = PaperOrder(
            order_id=self._next_order_id(),
            engine=self.engine,
            market_id=market_id,
            token_id=token_id,
            side=side_u,
            limit_price=price,
            quantity=size,
            created_at=created,
            arrival_at=created + timedelta(milliseconds=self.config.latency_ms),
            queue_ahead=self._queue_ahead(displayed),
            queue_uncertain=True,
            fill_model=self.config.queue_model.value,
            model_version=self.model_version,
            latency_ms=self.config.latency_ms,
            displayed_size_at_limit=displayed,
            execution_assumptions=self._assumptions(),
        )
        self._orders.append(order)
        return order

    def _eligible(self, order: PaperOrder, price: float, aggressor: str,
                  trade_through: bool) -> bool:
        if order.side == "BUY":
            if aggressor != "SELL" or price > order.limit_price:
                return False
        else:
            if aggressor != "BUY" or price < order.limit_price:
                return False
        if order.fill_model == "conservative":
            if trade_through:
                return True
            return price < order.limit_price if order.side == "BUY" \
                else price > order.limit_price
        return True

    def observe_trade(
        self,
        timestamp: Any,
        *,
        price: float,
        size: float,
        aggressor: str,
        trade_through: bool = False,
    ) -> None:
        at = _aware(timestamp, "timestamp")
        trade_price = _finite(price, "price")
        if trade_price < 0.0 or trade_price > 1.0:
            raise ValueError("price must be in [0, 1]")
        trade_size = _positive(size, "size")
        aggressor_u = aggressor.upper() if isinstance(aggressor, str) else aggressor
        if aggressor_u not in ("BUY", "SELL"):
            raise ValueError("aggressor must be BUY or SELL")
        if not isinstance(trade_through, bool):
            raise ValueError("trade_through must be boolean")
        for order in list(self._orders):
            if order.status not in ("OPEN", "PARTIAL"):
                continue
            if at < order.arrival_at:
                continue
            if not self._eligible(order, trade_price, aggressor_u, trade_through):
                continue
            if order.fill_model == "optimistic":
                fill_shares = order.remaining_quantity
            else:
                consumed = min(order.queue_ahead, trade_size)
                order.queue_ahead -= consumed
                left = trade_size - consumed
                fill_shares = min(order.remaining_quantity, left)
                trade_size -= fill_shares
            if fill_shares <= 0.0:
                continue
            fee = self._maker_fee(fill_shares, order.limit_price)
            fill = BrokerFill(
                fill_id=self._next_fill_id(),
                order_id=order.order_id,
                engine=self.engine,
                market_id=order.market_id,
                token_id=order.token_id,
                side=order.side,
                price=order.limit_price,
                shares=fill_shares,
                fee_usd=fee,
                timestamp=at,
                liquidity_role="maker",
            )
            self._fills.append(fill)
            order.filled_quantity += fill_shares
            order.status = "FILLED" if order.remaining_quantity <= 1e-12 else "PARTIAL"
            self._apply_fill(fill)

    def _apply_fill(self, fill: BrokerFill) -> None:
        token = fill.token_id
        shares = fill.shares if fill.side == "BUY" else -fill.shares
        self._positions[token] = self._positions.get(token, 0.0) + shares
        if fill.side == "BUY":
            self._cash -= fill.notional_usd + fill.fee_usd
            self._cost_basis[token] = (
                self._cost_basis.get(token, 0.0) + fill.notional_usd + fill.fee_usd
            )
        else:
            self._cash += fill.notional_usd - fill.fee_usd
            position_before = self._positions.get(token, 0.0) + fill.shares
            basis = self._cost_basis.get(token, 0.0)
            if position_before > 0.0:
                removed = basis * (fill.shares / position_before)
                self._cost_basis[token] = max(basis - removed, 0.0)
        if abs(self._positions[token]) <= 1e-12:
            self._positions[token] = 0.0

    def reprice(
        self,
        order_id: str,
        *,
        new_limit_price: float,
        at: Any,
        best_bid: float | None,
        best_ask: float | None,
        displayed_size_at_limit: float,
    ) -> PaperOrder:
        order = self._find(order_id)
        if order.status not in ("OPEN", "PARTIAL"):
            raise ValueError("can only reprice an active order")
        timestamp = _aware(at, "at")
        price = _finite(new_limit_price, "new_limit_price")
        if price < 0.0 or price > 1.0:
            raise ValueError("new_limit_price must be in [0, 1]")
        units = price / self.config.tick_size
        if abs(units - round(units)) > 1e-9:
            raise ValueError("new_limit_price must be on the market tick")
        if order.side == "BUY" and best_ask is not None and price >= best_ask:
            raise ValueError("post-only reprice would cross the ask")
        if order.side == "SELL" and best_bid is not None and price <= best_bid:
            raise ValueError("post-only reprice would cross the bid")
        old_price = order.limit_price
        old_queue = order.queue_ahead
        order.limit_price = price
        order.displayed_size_at_limit = _finite(
            displayed_size_at_limit, "displayed_size_at_limit")
        order.queue_ahead = self._queue_ahead(order.displayed_size_at_limit)
        order.arrival_at = timestamp + timedelta(milliseconds=self.config.latency_ms)
        order.repricing_history.append({
            "at": format_utc(timestamp),
            "old_limit_price": old_price,
            "new_limit_price": price,
            "old_queue_ahead": old_queue,
            "new_queue_ahead": order.queue_ahead,
        })
        return order

    def cancel(self, order_id: str, *, at: Any, reason: str = "manual") -> PaperOrder:
        order = self._find(order_id)
        if order.status not in ("OPEN", "PARTIAL"):
            raise ValueError("can only cancel an active order")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("reason must be nonempty")
        order.status = "CANCELLED"
        order.cancel_time = _aware(at, "at")
        order.cancel_reason = reason.strip()
        return order

    def expire_orders(self, at: Any) -> tuple[PaperOrder, ...]:
        timestamp = _aware(at, "at")
        expired: list[PaperOrder] = []
        for order in self._orders:
            if order.status not in ("OPEN", "PARTIAL"):
                continue
            if order.created_at + timedelta(
                seconds=self.config.max_order_lifetime_seconds
            ) <= timestamp:
                order.status = "EXPIRED"
                order.cancel_time = timestamp
                order.cancel_reason = "expired"
                expired.append(order)
        return tuple(expired)

    def _find(self, order_id: str) -> PaperOrder:
        for order in self._orders:
            if order.order_id == order_id:
                return order
        raise ValueError(f"unknown order_id: {order_id!r}")

    def execute_taker(
        self,
        request: TakerRequest,
        *,
        asks: Iterable[tuple[float, float]],
        bids: Iterable[tuple[float, float]],
        max_shares: float | None = None,
        at: Any = None,
    ) -> TakerExecution:
        if not isinstance(request, TakerRequest):
            raise ValueError("request must be TakerRequest")
        if request.side == "BUY":
            levels = _levels(asks, "asks")
        else:
            levels = _levels(bids, "bids", descending=True)
        result = walk_taker_book(
            levels,
            shares=request.shares,
            max_top_fraction=request.max_top_fraction,
            fee_schedule=self.fee_schedule,
            min_order_size=self.config.min_order_size,
            max_shares=max_shares,
        )
        if result.executable and result.filled_shares > 0.0:
            fill = BrokerFill(
                fill_id=self._next_fill_id(),
                order_id=f"taker-{request.market_id}-{request.token_id}",
                engine=self.engine,
                market_id=request.market_id,
                token_id=request.token_id,
                side=request.side,
                price=result.average_price or 0.0,
                shares=result.filled_shares,
                fee_usd=result.fee_usd,
                timestamp=(
                    _aware(at, "at") if at is not None
                    else datetime.now(timezone.utc)
                ),
                liquidity_role="taker",
            )
            self._fills.append(fill)
            self._apply_fill(fill)
        return result

    def record_markout(
        self, fill_id: str, horizon: str, reference_price: float,
    ) -> BrokerFill:
        if not isinstance(horizon, str) or not horizon.strip():
            raise ValueError("horizon must be nonempty")
        reference = _finite(reference_price, "reference_price")
        if reference < 0.0 or reference > 1.0:
            raise ValueError("reference_price must be in [0, 1]")
        fill = next((f for f in self._fills if f.fill_id == fill_id), None)
        if fill is None:
            raise ValueError(f"unknown fill_id: {fill_id!r}")
        markout = (reference - fill.price) if fill.side == "BUY" \
            else (fill.price - reference)
        fill.markouts[horizon.strip()] = markout
        values = list(fill.markouts.values())
        fill.adverse_selection = any(value < 0.0 for value in values)
        if fill.adverse_selection:
            fill.markout_status = "adverse"
        elif values and all(value > 0.0 for value in values):
            fill.markout_status = "favorable"
        else:
            fill.markout_status = "neutral"
        return fill

    def settle(
        self,
        *,
        token_id: str,
        outcome: str,
        at: Any,
        payout_per_share: float | None = None,
    ) -> SettlementPnl:
        timestamp = _aware(at, "at")
        shares = self.position(token_id)
        if shares <= 0.0:
            raise ValueError("no long position to settle")
        if payout_per_share is None:
            label = token_id.strip().lower()
            outcome_l = outcome.strip().lower() if isinstance(outcome, str) else ""
            if outcome_l not in ("up", "down"):
                raise ValueError("outcome must be up or down")
            if label in ("up", "yes"):
                payout = 1.0 if outcome_l == "up" else 0.0
            elif label in ("down", "no"):
                payout = 1.0 if outcome_l == "down" else 0.0
            else:
                raise ValueError("payout_per_share required for opaque token ids")
        else:
            payout = _finite(payout_per_share, "payout_per_share")
            if payout < 0.0 or payout > 1.0:
                raise ValueError("payout_per_share must be in [0, 1]")
        payout_usd = shares * payout
        basis = self._cost_basis.get(token_id, 0.0)
        realized = payout_usd - basis
        self._cash += payout_usd
        self._positions[token_id] = 0.0
        self._cost_basis[token_id] = 0.0
        return SettlementPnl(token_id, shares, payout_usd, basis, realized, timestamp)


def load_broker_config(path: str | Path) -> BrokerConfig:
    return load_dataclass_config(path, BrokerConfig)
