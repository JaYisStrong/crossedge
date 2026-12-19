"""Causal shared feature layer (Phase 3).

Every feature in a snapshot is computed only from observations whose
``received_timestamp`` is at or before the snapshot time (and whose source
timestamp is also at or before it).  Appending future events can therefore
never change an earlier snapshot, which the test suite checks by recomputing
on truncated histories.

Two reference roles are kept strictly separate:

* ``settlement`` -- archived Chainlink BTC/USD observations.  These can settle
  markets.
* ``proxy_shadow`` -- a deterministic 60-second TWAP proxy synthesized from
  public Binance + Coinbase spot.  It is a model input only and is never a
  settlement source, never labelled Chainlink, and never used to fabricate a
  label.

The layer is paper-only: no network, wallet, signing, credential, or order
capability exists here.
"""

from __future__ import annotations

import bisect
import json
import math
from dataclasses import dataclass, field, fields
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from .b1 import B1Result, b1_details
from .timeutil import format_utc, parse_utc

__all__ = [
    "CHAINLINK_REFERENCE_SOURCES", "PROXY_SHADOW_SOURCE",
    "FeatureConfig", "load_feature_config", "FeatureSnapshot",
    "FeatureTracker", "infer_trade_direction",
]

CHAINLINK_REFERENCE_SOURCES = frozenset({
    "chainlink_btc_usd", "chainlink_twap60", "chainlink_twap30",
})
PROXY_SHADOW_SOURCE = "binance_coinbase_twap60_proxy"
_REFERENCE_ROLES = frozenset({"settlement", "proxy_shadow"})
_CONFIG_KEYS = frozenset({
    "schema_version", "config_version", "windows", "ewma_lambda", "ema_span",
    "zscore_window", "trade_window_seconds", "max_feed_age_seconds",
    "initial_phase_end_seconds", "selective_phase_end_seconds",
    "market_duration_seconds", "closing_window_seconds", "obi_levels",
    "require_book", "eps",
})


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
class FeatureConfig:
    windows: tuple[int, ...] = (1, 5, 15, 30, 60)
    ewma_lambda: float = 0.94
    ema_span: int = 20
    zscore_window: int = 60
    trade_window_seconds: float = 60.0
    max_feed_age_seconds: float = 5.0
    initial_phase_end_seconds: float = 180.0
    selective_phase_end_seconds: float = 240.0
    market_duration_seconds: float = 300.0
    closing_window_seconds: float = 60.0
    obi_levels: int = 1
    require_book: bool = False
    eps: float = 1e-12
    schema_version: int = 1
    config_version: str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.schema_version, bool) or self.schema_version != 1:
            raise ValueError("unsupported feature config schema_version")
        raw_windows = tuple(self.windows)
        if not raw_windows:
            raise ValueError("windows must be nonempty")
        normalized: list[int] = []
        for window in raw_windows:
            if isinstance(window, bool) or not isinstance(window, int) or window <= 0:
                raise ValueError("windows must be positive integers")
            normalized.append(window)
        if len(set(normalized)) != len(normalized):
            raise ValueError("windows must be unique")
        object.__setattr__(self, "windows", tuple(sorted(normalized)))
        lam = _finite(self.ewma_lambda, "ewma_lambda")
        if not 0.0 < lam < 1.0:
            raise ValueError("ewma_lambda must be in (0, 1)")
        if isinstance(self.ema_span, bool) or not isinstance(self.ema_span, int) \
                or self.ema_span < 2:
            raise ValueError("ema_span must be an integer >= 2")
        if isinstance(self.zscore_window, bool) \
                or not isinstance(self.zscore_window, int) \
                or self.zscore_window < 2:
            raise ValueError("zscore_window must be an integer >= 2")
        _positive(self.trade_window_seconds, "trade_window_seconds")
        _positive(self.max_feed_age_seconds, "max_feed_age_seconds")
        initial = _positive(self.initial_phase_end_seconds,
                            "initial_phase_end_seconds")
        selective = _positive(self.selective_phase_end_seconds,
                              "selective_phase_end_seconds")
        duration = _positive(self.market_duration_seconds,
                             "market_duration_seconds")
        if not initial < selective < duration:
            raise ValueError("phase boundaries must increase within market duration")
        closing = _positive(self.closing_window_seconds, "closing_window_seconds")
        if closing > duration:
            raise ValueError("closing_window_seconds must not exceed market duration")
        if isinstance(self.obi_levels, bool) or not isinstance(self.obi_levels, int) \
                or self.obi_levels < 1:
            raise ValueError("obi_levels must be an integer >= 1")
        if not isinstance(self.require_book, bool):
            raise ValueError("require_book must be boolean")
        eps = _finite(self.eps, "eps")
        if eps <= 0.0:
            raise ValueError("eps must be positive")
        if self.config_version is not None and (
            not isinstance(self.config_version, str)
            or not self.config_version.strip()
        ):
            raise ValueError("config_version must be nonempty")


def load_feature_config(path: str | Path) -> FeatureConfig:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("feature config must be a JSON object")
    unknown = set(raw) - _CONFIG_KEYS
    if unknown:
        raise ValueError(f"unknown feature config keys: {sorted(unknown)}")
    payload = dict(raw)
    if "windows" in payload:
        if not isinstance(payload["windows"], list):
            raise ValueError("windows must be a JSON list")
        payload["windows"] = tuple(payload["windows"])
    return FeatureConfig(**payload)


@dataclass(frozen=True)
class _SpotPoint:
    timestamp: datetime
    value: float
    source: str
    received_timestamp: datetime
    sequence: int


@dataclass(frozen=True)
class _BookPoint:
    timestamp: datetime
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]
    received_timestamp: datetime
    sequence: int


@dataclass(frozen=True)
class _TradePoint:
    timestamp: datetime
    token_id: str
    price: float
    size: float
    side: str | None
    received_timestamp: datetime
    sequence: int


@dataclass(frozen=True)
class FeatureSnapshot:
    market_id: str
    token_id: str
    as_of: datetime
    reference_role: str
    source: str | None
    spot: float | None
    strike: float
    seconds_remaining: float
    seconds_since_open: float
    phase: str
    fraction_closing_window_observed: float
    distance_from_strike: float | None
    returns: dict[int, float | None]
    return_acceleration: float | None
    directional_persistence: float | None
    ewma_volatility_per_second: float | None
    realized_volatility: dict[int, float | None]
    per_second_volatility: float | None
    remaining_horizon_volatility: float | None
    ema: float | None
    ema_deviation: float | None
    rolling_std: float | None
    zscore: float | None
    recent_move_vs_volatility: float | None
    reversal_frequency: float | None
    volatility_adjusted_distance: float | None
    best_bid: float | None
    best_ask: float | None
    midpoint: float | None
    spread: float | None
    bid_depth: float | None
    ask_depth: float | None
    obi: float | None
    book_age_seconds: float | None
    book_update_frequency: float | None
    bid_depth_change: float | None
    ask_depth_change: float | None
    level_depth: dict[str, tuple[tuple[float, float], ...]]
    book_inconsistent: bool
    aggressive_buy_volume: float
    aggressive_sell_volume: float
    trade_imbalance: float | None
    trade_intensity: float | None
    average_trade_size: float | None
    trade_count: int
    trade_direction_estimated: bool
    feed_age_seconds: float | None
    source_to_receive_delay_seconds: float | None
    missing_sample_count: int
    binance_chainlink_disagreement: float | None
    spot_by_source: dict[str, float | None]
    availability: dict[str, bool]
    critical_reasons: tuple[str, ...]
    data_quality_flags: tuple[str, ...]
    data_valid: bool
    b1_probability_up: float | None
    b1_z: float | None
    b1_formula_region: str | None
    b1_deterministic: bool | None
    observed_integral: float

    @property
    def avg_trade_size(self) -> float | None:
        """Alias for :attr:`average_trade_size` used by the spec wording."""
        return self.average_trade_size

    def to_dict(self) -> dict[str, Any]:
        payload = {
            "market_id": self.market_id,
            "token_id": self.token_id,
            "as_of": format_utc(self.as_of),
            "reference_role": self.reference_role,
            "source": self.source,
            "spot": self.spot,
            "strike": self.strike,
            "seconds_remaining": self.seconds_remaining,
            "seconds_since_open": self.seconds_since_open,
            "phase": self.phase,
            "fraction_closing_window_observed": self.fraction_closing_window_observed,
            "distance_from_strike": self.distance_from_strike,
            "returns": {str(k): v for k, v in self.returns.items()},
            "return_acceleration": self.return_acceleration,
            "directional_persistence": self.directional_persistence,
            "ewma_volatility_per_second": self.ewma_volatility_per_second,
            "realized_volatility": {
                str(k): v for k, v in self.realized_volatility.items()
            },
            "per_second_volatility": self.per_second_volatility,
            "remaining_horizon_volatility": self.remaining_horizon_volatility,
            "ema": self.ema,
            "ema_deviation": self.ema_deviation,
            "rolling_std": self.rolling_std,
            "zscore": self.zscore,
            "recent_move_vs_volatility": self.recent_move_vs_volatility,
            "reversal_frequency": self.reversal_frequency,
            "volatility_adjusted_distance": self.volatility_adjusted_distance,
            "best_bid": self.best_bid,
            "best_ask": self.best_ask,
            "midpoint": self.midpoint,
            "spread": self.spread,
            "bid_depth": self.bid_depth,
            "ask_depth": self.ask_depth,
            "obi": self.obi,
            "book_age_seconds": self.book_age_seconds,
            "book_update_frequency": self.book_update_frequency,
            "bid_depth_change": self.bid_depth_change,
            "ask_depth_change": self.ask_depth_change,
            "level_depth": {
                side: [list(level) for level in levels]
                for side, levels in self.level_depth.items()
            },
            "book_inconsistent": self.book_inconsistent,
            "aggressive_buy_volume": self.aggressive_buy_volume,
            "aggressive_sell_volume": self.aggressive_sell_volume,
            "trade_imbalance": self.trade_imbalance,
            "trade_intensity": self.trade_intensity,
            "average_trade_size": self.average_trade_size,
            "trade_count": self.trade_count,
            "trade_direction_estimated": self.trade_direction_estimated,
            "feed_age_seconds": self.feed_age_seconds,
            "source_to_receive_delay_seconds": self.source_to_receive_delay_seconds,
            "missing_sample_count": self.missing_sample_count,
            "binance_chainlink_disagreement": self.binance_chainlink_disagreement,
            "spot_by_source": dict(sorted(self.spot_by_source.items())),
            "availability": dict(sorted(self.availability.items())),
            "critical_reasons": list(self.critical_reasons),
            "data_quality_flags": list(self.data_quality_flags),
            "data_valid": self.data_valid,
            "b1_probability_up": self.b1_probability_up,
            "b1_z": self.b1_z,
            "b1_formula_region": self.b1_formula_region,
            "b1_deterministic": self.b1_deterministic,
            "observed_integral": self.observed_integral,
        }
        return payload


def infer_trade_direction(
    price: float,
    *,
    best_bid: float | None = None,
    best_ask: float | None = None,
    previous_price: float | None = None,
) -> tuple[str, bool]:
    """Infer aggressor side; the second value is always True (estimated)."""
    price_v = _finite(price, "price")
    if price_v < 0.0 or price_v > 1.0:
        raise ValueError("price must be in [0, 1]")
    if best_ask is not None and price_v >= _finite(best_ask, "best_ask"):
        return "BUY", True
    if best_bid is not None and price_v <= _finite(best_bid, "best_bid"):
        return "SELL", True
    if previous_price is not None:
        previous = _finite(previous_price, "previous_price")
        if price_v > previous:
            return "BUY", True
        if price_v < previous:
            return "SELL", True
    if best_bid is not None and best_ask is not None:
        mid = (float(best_bid) + float(best_ask)) / 2.0
        return ("BUY" if price_v >= mid else "SELL"), True
    return "BUY", True


def _interpolate(points: Sequence[tuple[datetime, float]],
                 target: datetime) -> float | None:
    if not points:
        return None
    if target < points[0][0] or target > points[-1][0]:
        return None
    times = [p[0] for p in points]
    index = bisect.bisect_right(times, target) - 1
    if index < 0:
        return None
    if index >= len(points) - 1:
        return points[-1][1]
    t0, v0 = points[index]
    t1, v1 = points[index + 1]
    span = (t1 - t0).total_seconds()
    if span <= 0.0:
        return v1
    weight = (target - t0).total_seconds() / span
    return v0 + weight * (v1 - v0)


def _second_grid(start: datetime, end: datetime) -> list[datetime]:
    if end < start:
        return []
    count = int(math.floor((end - start).total_seconds()))
    return [start + timedelta(seconds=i) for i in range(count + 1)]


class FeatureTracker:
    """Incrementally ingests causal events and produces point-in-time snapshots."""

    def __init__(
        self,
        *,
        config: FeatureConfig,
        market_id: str,
        window_start: Any,
        close_timestamp: Any,
        strike: float,
        equality_resolves_up: bool = True,
        reference_role: str = "settlement",
    ) -> None:
        if not isinstance(config, FeatureConfig):
            raise ValueError("config must be FeatureConfig")
        if not isinstance(market_id, str) or not market_id.strip():
            raise ValueError("market_id must be nonempty")
        start = _aware(window_start, "window_start")
        close = _aware(close_timestamp, "close_timestamp")
        if close <= start:
            raise ValueError("close_timestamp must follow window_start")
        strike_v = _finite(strike, "strike")
        if strike_v <= 0.0:
            raise ValueError("strike must be positive")
        if not isinstance(equality_resolves_up, bool):
            raise ValueError("equality_resolves_up must be boolean")
        if reference_role not in _REFERENCE_ROLES:
            raise ValueError(f"reference_role must be one of {sorted(_REFERENCE_ROLES)}")
        self.config = config
        self.market_id = market_id.strip()
        self.window_start = start
        self.close_timestamp = close
        self.strike = strike_v
        self.equality_resolves_up = equality_resolves_up
        self.reference_role = reference_role
        self._spots: list[_SpotPoint] = []
        self._books: list[_BookPoint] = []
        self._trades: list[_TradePoint] = []
        self._sequence = 0

    # -- ingestion -----------------------------------------------------
    def _next_sequence(self) -> int:
        self._sequence += 1
        return self._sequence

    @staticmethod
    def _insert(items: list[Any], item: Any, key: Any) -> None:
        if not items or key(items[-1]) <= key(item):
            items.append(item)
        else:
            items.append(item)
            items.sort(key=key)

    def add_spot(
        self,
        timestamp: Any,
        value: float,
        *,
        source: str = "chainlink_btc_usd",
        received_timestamp: Any = None,
    ) -> None:
        ts = _aware(timestamp, "timestamp")
        price = _finite(value, "value")
        if price <= 0.0:
            raise ValueError("value must be positive")
        if not isinstance(source, str) or not source.strip():
            raise ValueError("source must be nonempty")
        received = ts if received_timestamp is None \
            else _aware(received_timestamp, "received_timestamp")
        point = _SpotPoint(ts, price, source.strip(), received, self._next_sequence())
        self._insert(self._spots, point,
                     key=lambda p: (p.timestamp, p.sequence))

    def add_book(
        self,
        bids: Iterable[tuple[float, float]],
        asks: Iterable[tuple[float, float]],
        *,
        timestamp: Any,
        received_timestamp: Any = None,
    ) -> None:
        ts = _aware(timestamp, "timestamp")
        received = ts if received_timestamp is None \
            else _aware(received_timestamp, "received_timestamp")
        bid_levels = self._levels(bids, "bids", reverse=True)
        ask_levels = self._levels(asks, "asks", reverse=False)
        point = _BookPoint(ts, bid_levels, ask_levels, received,
                           self._next_sequence())
        self._insert(self._books, point, key=lambda p: (p.timestamp, p.sequence))

    @staticmethod
    def _levels(
        levels: Iterable[tuple[float, float]], name: str, *, reverse: bool,
    ) -> tuple[tuple[float, float], ...]:
        if isinstance(levels, (str, bytes, dict)):
            raise ValueError(f"{name} must be an iterable of (price, size) pairs")
        parsed: dict[float, float] = {}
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
                parsed[price] = size
        return tuple(sorted(parsed.items(), reverse=reverse))

    def add_trade(
        self,
        timestamp: Any,
        price: float,
        size: float,
        *,
        side: str | None = None,
        token_id: str = "yes",
        received_timestamp: Any = None,
    ) -> None:
        ts = _aware(timestamp, "timestamp")
        price_v = _finite(price, "price")
        size_v = _finite(size, "size")
        if price_v < 0.0 or price_v > 1.0:
            raise ValueError("price must be in [0, 1]")
        if size_v <= 0.0:
            raise ValueError("size must be positive")
        if side is not None:
            side = side.upper()
            if side not in ("BUY", "SELL"):
                raise ValueError("side must be BUY, SELL, or None")
        if not isinstance(token_id, str) or not token_id.strip():
            raise ValueError("token_id must be nonempty")
        received = ts if received_timestamp is None \
            else _aware(received_timestamp, "received_timestamp")
        point = _TradePoint(ts, token_id.strip(), price_v, size_v, side,
                            received, self._next_sequence())
        self._insert(self._trades, point,
                     key=lambda p: (p.timestamp, p.sequence))

    # -- causal views --------------------------------------------------
    def _visible_spots(self, as_of: datetime) -> list[_SpotPoint]:
        return [
            p for p in self._spots
            if p.timestamp <= as_of and p.received_timestamp <= as_of
        ]

    def _visible_books(self, as_of: datetime) -> list[_BookPoint]:
        return [
            p for p in self._books
            if p.timestamp <= as_of and p.received_timestamp <= as_of
        ]

    def _visible_trades(self, as_of: datetime) -> list[_TradePoint]:
        return [
            p for p in self._trades
            if p.timestamp <= as_of and p.received_timestamp <= as_of
        ]

    @staticmethod
    def _last_before(points: Sequence[Any], target: datetime,
                     key: Any) -> Any | None:
        best = None
        for point in points:
            if key(point) <= target:
                best = point
            else:
                break
        return best

    def _spot_series(self, spots: Sequence[_SpotPoint]) -> list[tuple[datetime, float]]:
        by_time: dict[datetime, float] = {}
        for point in spots:
            by_time[point.timestamp] = point.value
        return sorted(by_time.items())

    def _interpolated_returns(
        self, series: Sequence[tuple[datetime, float]], start: datetime,
        end: datetime,
    ) -> list[float]:
        grid = _second_grid(start, end)
        values = [_interpolate(series, ts) for ts in grid]
        returns: list[float] = []
        previous: float | None = None
        for value in values:
            if value is None or value <= 0.0:
                previous = None
                continue
            if previous is not None and previous > 0.0:
                returns.append(math.log(value / previous))
            previous = value
        return returns

    @staticmethod
    def _rms(values: Sequence[float]) -> float | None:
        if not values:
            return None
        return math.sqrt(sum(v * v for v in values) / len(values))

    @staticmethod
    def _mean(values: Sequence[float]) -> float | None:
        if not values:
            return None
        return sum(values) / len(values)

    @staticmethod
    def _std(values: Sequence[float]) -> float | None:
        if len(values) < 2:
            return None
        mean = sum(values) / len(values)
        variance = sum((v - mean) ** 2 for v in values) / (len(values) - 1)
        return math.sqrt(max(variance, 0.0))

    def _phase(self, elapsed: float) -> str:
        if elapsed < 0.0:
            return "pre_open"
        if elapsed >= (self.close_timestamp - self.window_start).total_seconds():
            return "closed"
        if elapsed < self.config.initial_phase_end_seconds:
            return "initial_observation"
        if elapsed < self.config.selective_phase_end_seconds:
            return "selective_opportunity"
        return "settlement_sensitive"

    def _observed_integral(
        self, series: Sequence[tuple[datetime, float]], as_of: datetime,
    ) -> float:
        window_start = self.close_timestamp - timedelta(
            seconds=self.config.closing_window_seconds)
        end = min(as_of, self.close_timestamp)
        if end <= window_start or not series:
            return 0.0
        points: list[tuple[datetime, float]] = [
            (ts, value) for ts, value in series
            if window_start <= ts <= end
        ]
        start_value = _interpolate(series, window_start)
        if start_value is not None and (
            not points or points[0][0] > window_start
        ):
            points.insert(0, (window_start, start_value))
        end_value = _interpolate(series, end)
        if end_value is not None and (not points or points[-1][0] < end):
            points.append((end, end_value))
        if len(points) < 2:
            return 0.0
        integral = 0.0
        for (t0, v0), (t1, v1) in zip(points, points[1:]):
            if t1 <= t0:
                continue
            integral += 0.5 * (v0 + v1) * (t1 - t0).total_seconds()
        return max(integral, 0.0)

    def snapshot(self, as_of: Any, *, token_id: str = "yes") -> FeatureSnapshot:
        at = _aware(as_of, "as_of")
        if not isinstance(token_id, str) or not token_id.strip():
            raise ValueError("token_id must be nonempty")
        token = token_id.strip()
        cfg = self.config
        spots = self._visible_spots(at)
        books = self._visible_books(at)
        trades = self._visible_trades(at)
        series = self._spot_series(spots)
        latest_spot = spots[-1] if spots else None
        spot = latest_spot.value if latest_spot is not None else None

        # Per-source latest values, explicitly labelled and never merged.
        spot_by_source: dict[str, float | None] = {}
        latest_by_source: dict[str, _SpotPoint] = {}
        for point in spots:
            latest_by_source[point.source] = point
        for source, point in latest_by_source.items():
            age = (at - point.received_timestamp).total_seconds()
            spot_by_source[source] = point.value if age <= cfg.max_feed_age_seconds \
                else None
        settlement_available = any(
            value is not None for source, value in spot_by_source.items()
            if source in CHAINLINK_REFERENCE_SOURCES
        )
        proxy_available = spot_by_source.get(PROXY_SHADOW_SOURCE) is not None
        binance = spot_by_source.get("binance_spot")
        chainlink = next(
            (spot_by_source[s] for s in sorted(CHAINLINK_REFERENCE_SOURCES)
             if spot_by_source.get(s) is not None), None
        )
        disagreement = None
        if binance is not None and chainlink is not None and chainlink != 0.0:
            disagreement = (binance - chainlink) / chainlink

        elapsed = (at - self.window_start).total_seconds()
        tau = max((self.close_timestamp - at).total_seconds(), 0.0)
        phase = self._phase(elapsed)
        fraction = 0.0
        if cfg.closing_window_seconds > 0.0:
            fraction = min(max(
                (at - (self.close_timestamp - timedelta(
                    seconds=cfg.closing_window_seconds))).total_seconds()
                / cfg.closing_window_seconds, 0.0), 1.0)

        returns: dict[int, float | None] = {}
        for window in cfg.windows:
            target = at - timedelta(seconds=window)
            earlier = self._last_before(series, target, key=lambda item: item[0])
            if spot is None or earlier is None or earlier[1] <= 0.0:
                returns[window] = None
            else:
                returns[window] = math.log(spot / earlier[1])

        realized: dict[int, float | None] = {}
        for window in cfg.windows:
            start = at - timedelta(seconds=window)
            realized[window] = self._rms(
                self._interpolated_returns(series, start, at))
        ewma_values = self._interpolated_returns(
            series, series[0][0] if series else at, at)
        ewma_variance: float | None = None
        if ewma_values:
            ewma_variance = 0.0
            for value in ewma_values:
                ewma_variance = (
                    cfg.ewma_lambda * ewma_variance
                    + (1.0 - cfg.ewma_lambda) * value * value
                )
        ewma_vol = math.sqrt(ewma_variance) if ewma_variance is not None else None
        fallback = realized.get(60)
        if fallback is None:
            for window in cfg.windows:
                if realized.get(window) is not None:
                    fallback = realized[window]
                    break
        sigma = ewma_vol if ewma_vol is not None and ewma_vol > 0.0 else fallback
        remaining_vol = sigma * math.sqrt(tau) if sigma is not None else None

        ema: float | None = None
        rolling_std: float | None = None
        zscore: float | None = None
        ema_deviation: float | None = None
        if series:
            values = [value for _, value in series]
            alpha = 2.0 / (cfg.ema_span + 1.0)
            ema = values[0]
            for value in values[1:]:
                ema = alpha * value + (1.0 - alpha) * ema
            recent = values[-cfg.zscore_window:]
            rolling_std = self._std(recent)
            if ema is not None:
                ema_deviation = spot - ema if spot is not None else None
            if rolling_std is not None and rolling_std > 0.0 and spot is not None:
                zscore = (spot - ema) / rolling_std
        one_second_returns = self._interpolated_returns(
            series, at - timedelta(seconds=60), at)
        reversal_frequency = None
        if len(one_second_returns) >= 2:
            signs = [1 if r > 0 else -1 if r < 0 else 0 for r in one_second_returns]
            changes = sum(
                1 for a, b in zip(signs, signs[1:]) if a != 0 and b != 0 and a != b
            )
            reversal_frequency = changes / (len(signs) - 1)
        recent_move_vs_vol = None
        if spot is not None and sigma is not None and sigma > 0.0:
            reference = _interpolate(series, at - timedelta(seconds=60))
            if reference is not None and reference > 0.0:
                recent_move_vs_vol = (
                    math.log(spot / reference) / (sigma * math.sqrt(60.0))
                )
        vol_adjusted_distance = None
        distance = spot - self.strike if spot is not None else None
        if spot is not None and sigma is not None and sigma > 0.0:
            vol_adjusted_distance = (
                (spot - self.strike) / (spot * sigma * math.sqrt(max(tau, 1.0)))
            )
        return_acceleration = None
        if returns.get(5) is not None and returns.get(1) is not None:
            return_acceleration = (returns[5] - returns[1]) / 4.0
        directional_persistence = None
        if one_second_returns:
            directional_persistence = sum(
                1 for r in one_second_returns if r > 0
            ) / len(one_second_returns)

        # Order book: most recent visible state only.
        latest_book = books[-1] if books else None
        previous_book = books[-2] if len(books) >= 2 else None
        best_bid = latest_book.bids[0][0] if latest_book and latest_book.bids else None
        best_ask = latest_book.asks[0][0] if latest_book and latest_book.asks else None
        midpoint = ((best_bid + best_ask) / 2.0
                    if best_bid is not None and best_ask is not None else None)
        spread = (best_ask - best_bid
                  if best_bid is not None and best_ask is not None else None)
        bid_depth = latest_book.bids[0][1] if latest_book and latest_book.bids else None
        ask_depth = latest_book.asks[0][1] if latest_book and latest_book.asks else None
        obi = None
        if latest_book:
            bid_vol = sum(size for _, size in latest_book.bids[:cfg.obi_levels])
            ask_vol = sum(size for _, size in latest_book.asks[:cfg.obi_levels])
            if bid_vol + ask_vol + cfg.eps > 0.0:
                obi = (bid_vol - ask_vol) / (bid_vol + ask_vol + cfg.eps)
        book_age = ((at - latest_book.timestamp).total_seconds()
                    if latest_book is not None else None)
        book_update_frequency = None
        if books:
            recent_books = [
                b for b in books
                if (at - b.timestamp).total_seconds() <= cfg.trade_window_seconds
            ]
            book_update_frequency = len(recent_books) / cfg.trade_window_seconds
        bid_depth_change = ask_depth_change = None
        if latest_book and previous_book:
            if latest_book.bids and previous_book.bids:
                bid_depth_change = latest_book.bids[0][1] - previous_book.bids[0][1]
            if latest_book.asks and previous_book.asks:
                ask_depth_change = latest_book.asks[0][1] - previous_book.asks[0][1]
        level_depth = {
            "bids": latest_book.bids[:5] if latest_book else (),
            "asks": latest_book.asks[:5] if latest_book else (),
        }
        book_inconsistent = bool(
            best_bid is not None and best_ask is not None and best_bid >= best_ask
        )

        # Trade flow, restricted to this token and the recent causal window.
        cutoff = at - timedelta(seconds=cfg.trade_window_seconds)
        recent_trades = [
            t for t in trades if t.token_id == token and t.timestamp >= cutoff
        ]
        buy_volume = sell_volume = 0.0
        estimated_any = False
        previous_price: float | None = None
        for trade in recent_trades:
            book = self._last_before(books, trade.timestamp,
                                     key=lambda p: p.timestamp)
            trade_bid = book.bids[0][0] if book and book.bids else None
            trade_ask = book.asks[0][0] if book and book.asks else None
            if trade.side is None:
                side, estimated = infer_trade_direction(
                    trade.price, best_bid=trade_bid, best_ask=trade_ask,
                    previous_price=previous_price)
            else:
                side, estimated = trade.side, False
            estimated_any = estimated_any or estimated
            if side == "BUY":
                buy_volume += trade.size
            elif side == "SELL":
                sell_volume += trade.size
            previous_price = trade.price
        total_volume = buy_volume + sell_volume
        trade_imbalance = (
            (buy_volume - sell_volume) / (total_volume + cfg.eps)
            if total_volume > 0.0 else None
        )
        trade_count = len(recent_trades)
        trade_intensity = trade_count / cfg.trade_window_seconds if trade_count else None
        average_trade_size = (
            sum(t.size for t in recent_trades) / trade_count
            if trade_count else None
        )

        # Data quality: critical failures force DATA_INVALID.
        critical: list[str] = []
        flags: list[str] = []
        feed_age = None
        source_delay = None
        if latest_spot is None:
            critical.append("spot_reference_missing")
        else:
            feed_age = max((at - latest_spot.received_timestamp).total_seconds(), 0.0)
            source_delay = max(
                (latest_spot.received_timestamp - latest_spot.timestamp).total_seconds(),
                0.0,
            )
            if feed_age > cfg.max_feed_age_seconds:
                critical.append("stale_reference_feed")
            if source_delay > cfg.max_feed_age_seconds:
                flags.append("source_to_receive_delay_exceeds_limit")
        if book_inconsistent:
            critical.append("book_inconsistent")
        if cfg.require_book and latest_book is None:
            critical.append("book_missing")
        if self.reference_role == "settlement" and latest_spot is not None \
                and latest_spot.source == PROXY_SHADOW_SOURCE:
            critical.append("proxy_is_not_settlement_source")
        missing_samples = 0
        for (t0, _), (t1, _) in zip(series, series[1:]):
            if (t1 - t0).total_seconds() > 2.0:
                missing_samples += 1
        if disagreement is not None and abs(disagreement) > 0.01:
            flags.append("binance_chainlink_disagreement")

        # B1 uses only the current reference series; the proxy is labelled and
        # never becomes a settlement observation.
        if self.reference_role == "proxy_shadow":
            reference_source: str | None = PROXY_SHADOW_SOURCE
        else:
            reference_source = next(
                (s for s in sorted(CHAINLINK_REFERENCE_SOURCES)
                 if s in latest_by_source), None)
        b1_series = (
            [(ts, value) for ts, value in series
             if any(p.timestamp == ts and p.source == reference_source for p in spots)]
            if reference_source else []
        )
        observed_integral = self._observed_integral(b1_series, at)
        b1: B1Result | None = None
        if spot is not None and sigma is not None:
            b1 = b1_details(
                spot, self.strike, tau, sigma,
                observed_integral=observed_integral if tau <= 60.0 else 0.0,
                equality_resolves_up=self.equality_resolves_up,
            )

        return FeatureSnapshot(
            market_id=self.market_id,
            token_id=token,
            as_of=at,
            reference_role=self.reference_role,
            source=latest_spot.source if latest_spot is not None else None,
            spot=spot,
            strike=self.strike,
            seconds_remaining=tau,
            seconds_since_open=elapsed,
            phase=phase,
            fraction_closing_window_observed=fraction,
            distance_from_strike=distance,
            returns=returns,
            return_acceleration=return_acceleration,
            directional_persistence=directional_persistence,
            ewma_volatility_per_second=ewma_vol,
            realized_volatility=realized,
            per_second_volatility=sigma,
            remaining_horizon_volatility=remaining_vol,
            ema=ema,
            ema_deviation=ema_deviation,
            rolling_std=rolling_std,
            zscore=zscore,
            recent_move_vs_volatility=recent_move_vs_vol,
            reversal_frequency=reversal_frequency,
            volatility_adjusted_distance=vol_adjusted_distance,
            best_bid=best_bid,
            best_ask=best_ask,
            midpoint=midpoint,
            spread=spread,
            bid_depth=bid_depth,
            ask_depth=ask_depth,
            obi=obi,
            book_age_seconds=book_age,
            book_update_frequency=book_update_frequency,
            bid_depth_change=bid_depth_change,
            ask_depth_change=ask_depth_change,
            level_depth=level_depth,
            book_inconsistent=book_inconsistent,
            aggressive_buy_volume=buy_volume,
            aggressive_sell_volume=sell_volume,
            trade_imbalance=trade_imbalance,
            trade_intensity=trade_intensity,
            average_trade_size=average_trade_size,
            trade_count=trade_count,
            trade_direction_estimated=estimated_any,
            feed_age_seconds=feed_age,
            source_to_receive_delay_seconds=source_delay,
            missing_sample_count=missing_samples,
            binance_chainlink_disagreement=disagreement,
            spot_by_source=spot_by_source,
            availability={
                "settlement_reference_available": settlement_available,
                "proxy_shadow_available": proxy_available,
                "rtds_archive_required": self.reference_role == "settlement",
            },
            critical_reasons=tuple(dict.fromkeys(critical)),
            data_quality_flags=tuple(dict.fromkeys(flags)),
            data_valid=not critical,
            b1_probability_up=b1.probability_up if b1 is not None else None,
            b1_z=b1.z if b1 is not None else None,
            b1_formula_region=b1.formula_region if b1 is not None else None,
            b1_deterministic=b1.deterministic if b1 is not None else None,
            observed_integral=observed_integral,
        )
