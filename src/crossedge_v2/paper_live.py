"""Paper-live forward observation for rolling BTC 5-minute Up/Down markets.

100% paper-only.  This module has no order-submission, signing, wallet,
credential, authenticated-endpoint, or live-mode path.  It is a separate
read-only public-feed consumer; it never attaches to or signals the live
recorder process.

The sealed holdout is checked before any storage write.  Live Chainlink is
unavailable under public-only rules, so a Binance+Coinbase 60-second TWAP proxy
may be a clearly labelled Engine B model input only when the strict strike
agreement filter passes.  The proxy never settles a market.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import re
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from .broker import BrokerConfig, PaperBroker, QueueModel, TakerRequest
from .decisions import CalibrationGate, MarketQuotes, TokenQuote
from .discovery import MarketCandidate, discover_active_markets
from .engine_a import EngineA, EngineAConfig, load_engine_a_config
from .engine_b import EngineB, EngineBConfig, load_engine_b_config
from .features import (
    PROXY_SHADOW_SOURCE,
    FeatureConfig,
    FeatureTracker,
    load_feature_config,
)
from .feeds import FeedClient
from .holdout import HoldoutGuard
from .metadata import FeeSchedule
from .paper_live_calibration import (
    CALIBRATION_SOURCE,
    FrozenCalibrator,
    load_frozen_calibrator,
)
from .paper_live_store import PaperLiveStore, StatusEvent
from .timeutil import format_utc, now_utc, parse_utc

__all__ = [
    "BookIntegrityError", "BookSequenceError", "CrossedBookError", "LiveBook",
    "PriceToBeatTracker", "WindowState", "PaperLiveWindow",
    "MarkoutScheduler", "MarkoutRecord", "RecorderProbe", "RecorderStatus",
    "PaperLiveConfig", "PaperLiveEndpoints", "load_paper_live_config",
    "PaperLiveRunner",
]

_logger = logging.getLogger(__name__)
_CLOCK = now_utc
_REQUIRED_CONFIG_KEYS = frozenset({
    "schema_version", "config_version", "mode", "recorder_pid_file",
    "sqlite_path", "parquet_root", "status_jsonl", "discovery_interval_seconds",
    "decision_interval_seconds", "latency_ms", "queue_model", "queue_fraction",
    "cancellation_uncertainty_shares", "maker_margin", "min_edge", "max_spread",
    "min_top_depth", "max_feed_age_seconds", "markout_horizons_seconds",
    "proxy_window_seconds", "strike_agreement_tolerance",
    "status_refresh_seconds", "max_runtime_seconds", "endpoints",
})
_OPTIONAL_CONFIG_KEYS = frozenset({
    "calibration_mode", "calibrator_path", "calibrator_sha256",
    "calibration_source", "clob_ping_interval_seconds",
    "clob_ping_timeout_seconds",
})
_CONFIG_KEYS = _REQUIRED_CONFIG_KEYS | _OPTIONAL_CONFIG_KEYS
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CALIBRATION_MODES = frozenset({"frozen_validation", "live_warmup"})
_RESYNC_GAP_KINDS = frozenset({
    "disconnect", "stall", "bad_frame", "feed_task_error",
    "book_integrity", "book_sequence", "crossed_delta",
})
_ENDPOINT_KEYS = frozenset({
    "gamma_events_url", "polymarket_clob_ws", "binance_ws", "coinbase_ws",
})
_MODE = "paper_live_observation"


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


def _nonnegative(value: Any, name: str) -> float:
    number = _finite(value, name)
    if number < 0.0:
        raise ValueError(f"{name} must be non-negative")
    return number


def _aware(value: Any, name: str) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError(f"{name} must be a timezone-aware datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def _url(value: Any, name: str, schemes: tuple[str, ...]) -> str:
    if not isinstance(value, str) or not value.startswith(schemes):
        raise ValueError(f"{name} must start with one of {schemes}")
    if any(ch.isspace() for ch in value):
        raise ValueError(f"{name} must not contain whitespace")
    return value


@dataclass(frozen=True)
class PaperLiveEndpoints:
    gamma_events_url: str
    polymarket_clob_ws: str
    binance_ws: str
    coinbase_ws: str

    def __post_init__(self) -> None:
        _url(self.gamma_events_url, "gamma_events_url", ("https://",))
        _url(self.polymarket_clob_ws, "polymarket_clob_ws", ("wss://", "ws://"))
        _url(self.binance_ws, "binance_ws", ("wss://", "ws://"))
        _url(self.coinbase_ws, "coinbase_ws", ("wss://", "ws://"))

    def to_dict(self) -> dict[str, str]:
        return {
            "gamma_events_url": self.gamma_events_url,
            "polymarket_clob_ws": self.polymarket_clob_ws,
            "binance_ws": self.binance_ws,
            "coinbase_ws": self.coinbase_ws,
        }


@dataclass(frozen=True)
class PaperLiveConfig:
    config_version: str
    recorder_pid_file: str
    sqlite_path: str
    parquet_root: str
    status_jsonl: str
    discovery_interval_seconds: float
    decision_interval_seconds: float
    latency_ms: float
    queue_model: QueueModel
    queue_fraction: float
    cancellation_uncertainty_shares: float
    maker_margin: float
    min_edge: float
    max_spread: float
    min_top_depth: float
    max_feed_age_seconds: float
    markout_horizons_seconds: tuple[int, ...]
    proxy_window_seconds: float
    strike_agreement_tolerance: float
    status_refresh_seconds: float
    max_runtime_seconds: float
    endpoints: PaperLiveEndpoints
    mode: str = _MODE
    schema_version: int = 1
    calibration_mode: str = "live_warmup"
    calibrator_path: str | None = None
    calibrator_sha256: str | None = None
    calibration_source: str | None = None
    clob_ping_interval_seconds: float = 20.0
    clob_ping_timeout_seconds: float = 20.0

    def __post_init__(self) -> None:
        if isinstance(self.schema_version, bool) or self.schema_version != 1:
            raise ValueError("unsupported paper-live config schema_version")
        if self.mode != _MODE:
            raise ValueError("paper-live mode must be paper_live_observation")
        if self.calibration_mode not in _CALIBRATION_MODES:
            raise ValueError(
                "calibration_mode must be frozen_validation or live_warmup")
        if self.calibrator_path is not None:
            if not isinstance(self.calibrator_path, str) \
                    or not self.calibrator_path.strip():
                raise ValueError("calibrator_path must be nonempty when set")
        if self.calibrator_sha256 is not None:
            if not isinstance(self.calibrator_sha256, str) \
                    or not _SHA256_RE.fullmatch(self.calibrator_sha256):
                raise ValueError(
                    "calibrator_sha256 must be a lowercase 64-hex SHA-256 pin")
        if (self.calibrator_path is None) != (self.calibrator_sha256 is None):
            raise ValueError(
                "calibrator_path and calibrator_sha256 must be provided together")
        if self.calibration_source is not None \
                and self.calibration_source != CALIBRATION_SOURCE:
            raise ValueError(
                f"calibration_source must be {CALIBRATION_SOURCE!r}")
        if self.calibrator_path is not None \
                and self.calibration_source != CALIBRATION_SOURCE:
            raise ValueError(
                "calibrator artifacts require calibration_source="
                f"{CALIBRATION_SOURCE!r}")
        if self.calibration_mode == "frozen_validation":
            if self.calibrator_path is None or self.calibrator_sha256 is None:
                raise ValueError(
                    "frozen_validation requires calibrator_path and "
                    "calibrator_sha256")
            if self.calibration_source != CALIBRATION_SOURCE:
                raise ValueError(
                    "frozen_validation requires calibration_source="
                    f"{CALIBRATION_SOURCE!r}")
        _positive(self.clob_ping_interval_seconds,
                  "clob_ping_interval_seconds")
        _positive(self.clob_ping_timeout_seconds,
                  "clob_ping_timeout_seconds")
        for name in (
            "config_version", "recorder_pid_file", "sqlite_path", "parquet_root",
            "status_jsonl",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be nonempty")
        for name in (
            "discovery_interval_seconds", "decision_interval_seconds",
            "status_refresh_seconds", "max_runtime_seconds",
            "proxy_window_seconds",
        ):
            _positive(getattr(self, name), name)
        for name in (
            "latency_ms", "maker_margin", "min_edge", "max_spread",
            "min_top_depth", "max_feed_age_seconds", "strike_agreement_tolerance",
        ):
            _nonnegative(getattr(self, name), name)
        _positive(self.queue_fraction, "queue_fraction")
        _nonnegative(self.cancellation_uncertainty_shares,
                     "cancellation_uncertainty_shares")
        if not isinstance(self.queue_model, QueueModel):
            object.__setattr__(self, "queue_model", QueueModel(self.queue_model))
        horizons = tuple(self.markout_horizons_seconds)
        if not horizons:
            raise ValueError("markout_horizons_seconds must be nonempty")
        normalized = []
        for horizon in horizons:
            if isinstance(horizon, bool) or not isinstance(horizon, int) or horizon <= 0:
                raise ValueError("markout horizons must be positive integers")
            normalized.append(horizon)
        object.__setattr__(self, "markout_horizons_seconds",
                           tuple(sorted(set(normalized))))
        if not isinstance(self.endpoints, PaperLiveEndpoints):
            raise ValueError("endpoints must be PaperLiveEndpoints")

    def broker_config(self) -> BrokerConfig:
        return BrokerConfig(
            latency_ms=self.latency_ms,
            queue_model=self.queue_model,
            queue_fraction=self.queue_fraction,
            cancellation_uncertainty_shares=self.cancellation_uncertainty_shares,
            min_order_size=5.0,
            tick_size=0.01,
        )


def load_paper_live_config(path: str | Path) -> PaperLiveConfig:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("paper-live config must be a JSON object")
    unknown = set(raw) - _CONFIG_KEYS
    if unknown:
        raise ValueError(f"unknown paper-live config keys: {sorted(unknown)}")
    missing = _REQUIRED_CONFIG_KEYS - set(raw)
    if missing:
        raise ValueError(f"missing paper-live config keys: {sorted(missing)}")
    payload = dict(raw)
    endpoints = payload.get("endpoints")
    if not isinstance(endpoints, dict):
        raise ValueError("endpoints must be an object")
    endpoint_unknown = set(endpoints) - _ENDPOINT_KEYS
    if endpoint_unknown:
        raise ValueError(f"unknown endpoint keys: {sorted(endpoint_unknown)}")
    if set(endpoints) != _ENDPOINT_KEYS:
        raise ValueError("endpoints must contain exactly the public endpoint keys")
    payload["endpoints"] = PaperLiveEndpoints(**endpoints)
    payload["markout_horizons_seconds"] = tuple(
        payload["markout_horizons_seconds"])
    return PaperLiveConfig(**payload)


class BookIntegrityError(ValueError):
    """A public book snapshot violated sort order or best bid/ask integrity."""


class BookSequenceError(BookIntegrityError):
    """A NEX delta arrived out of sequence or for a rolled epoch."""

    def __init__(
        self, reason: str, asset_id: str, *, payload: Mapping[str, Any] | None = None,
        expected_epoch: str | None = None, expected_seq: int | None = None,
        got_epoch: str | None = None, got_seq: int | None = None,
    ) -> None:
        self.reason = reason
        self.asset_id = asset_id
        self.expected_epoch = expected_epoch
        self.expected_seq = expected_seq
        self.got_epoch = got_epoch
        self.got_seq = got_seq
        self.payload = dict(payload) if isinstance(payload, Mapping) else payload
        if reason == "seq_gap":
            message = (
                f"seq_gap for {asset_id}: expected {expected_seq}, "
                f"got {got_seq} (epoch {got_epoch})")
        elif reason == "epoch_rollover":
            message = (
                f"epoch_rollover for {asset_id}: expected epoch "
                f"{expected_epoch} seq {expected_seq}, got epoch {got_epoch} "
                f"seq {got_seq}")
        elif reason == "delta_before_snapshot":
            message = (
                f"delta_before_snapshot for {asset_id}: got epoch {got_epoch} "
                f"seq {got_seq}")
        else:
            message = (
                f"{reason} for {asset_id}: expected epoch {expected_epoch} "
                f"seq {expected_seq}, got epoch {got_epoch} seq {got_seq}")
        super().__init__(message)


class CrossedBookError(BookIntegrityError):
    """A price-change delta crossed the book and was rolled back."""

    def __init__(self, diagnostics: Mapping[str, Any]) -> None:
        self.diagnostics = dict(diagnostics)
        super().__init__(
            f"crossed book for {self.diagnostics.get('asset_id')}: best bid "
            f"{self.diagnostics.get('after_best_bid')} >= best ask "
            f"{self.diagnostics.get('after_best_ask')}")


def _level(value: Any, field: str) -> tuple[float, float]:
    if not isinstance(value, dict):
        raise BookIntegrityError(f"{field} must be an object")
    try:
        price = float(value.get("price"))
        size = float(value.get("size"))
    except (TypeError, ValueError) as exc:
        raise BookIntegrityError(f"{field} has invalid price/size") from exc
    if not math.isfinite(price) or not math.isfinite(size):
        raise BookIntegrityError(f"{field} has non-finite price/size")
    if price < 0.0 or price > 1.0 or size < 0.0:
        raise BookIntegrityError(f"{field} has out-of-range price/size")
    return price, size


class LiveBook:
    """Aggregate CLOB book with strict asset-id filtering and integrity checks."""

    def __init__(self, subscribed_assets: Iterable[str]) -> None:
        assets = set(subscribed_assets)
        if not assets or any(not isinstance(a, str) or not a for a in assets):
            raise ValueError("subscribed_assets must be nonempty strings")
        self.subscribed_assets = frozenset(assets)
        self._books: dict[str, dict[str, dict[float, float]]] = {}
        self._meta: dict[str, dict[str, Any]] = {}
        self._latest_epoch: str | None = None
        self._latest_seq: int | None = None
        self.ignored_asset_updates = 0
        self.integrity_violations = 0

    def assets(self) -> set[str]:
        return set(self._books)

    def _book(self, asset_id: str) -> dict[str, dict[float, float]]:
        return self._books.setdefault(asset_id, {"bids": {}, "asks": {}})

    def epoch_seq(self, asset_id: str) -> tuple[str | None, int | None]:
        meta = self._meta.get(asset_id)
        if meta is None:
            return None, None
        return meta.get("epoch"), meta.get("seq")

    def latest_epoch_seq(self) -> tuple[str | None, int | None]:
        return self._latest_epoch, self._latest_seq

    @staticmethod
    def _nex_epoch_seq(payload: Mapping[str, Any], label: str) -> tuple[str, int]:
        epoch = payload.get("epoch")
        seq = payload.get("seq")
        if not isinstance(epoch, str) or not epoch.strip():
            raise BookIntegrityError(f"{label} missing NEX epoch")
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            raise BookIntegrityError(f"{label} missing or invalid NEX seq")
        return epoch.strip(), seq

    @staticmethod
    def _log_empty_hash(hash_value: Any, kind: str, asset_id: str,
                        epoch: str, seq: int) -> None:
        if hash_value is None or (isinstance(hash_value, str)
                                  and not hash_value.strip()):
            _logger.debug(
                "ignoring empty NEX %s hash for asset %s epoch=%s seq=%s",
                kind, asset_id, epoch, seq)

    def apply_snapshot(self, payload: Mapping[str, Any]) -> None:
        if not isinstance(payload, Mapping):
            raise BookIntegrityError("book snapshot must be an object")
        asset_id = payload.get("asset_id")
        if not isinstance(asset_id, str) or not asset_id:
            raise BookIntegrityError("book snapshot missing asset_id")
        if asset_id not in self.subscribed_assets:
            self.ignored_asset_updates += 1
            return
        bids_raw = payload.get("bids")
        asks_raw = payload.get("asks")
        if not isinstance(bids_raw, list) or not isinstance(asks_raw, list):
            raise BookIntegrityError("book snapshot requires bids and asks lists")
        bids = [_level(item, "bids[]") for item in bids_raw]
        asks = [_level(item, "asks[]") for item in asks_raw]
        bid_prices = [price for price, size in bids if size > 0.0]
        ask_prices = [price for price, size in asks if size > 0.0]
        valid = True

        def monotonic(prices: list[float]) -> bool:
            if len(prices) < 2:
                return True
            increasing = all(a < b for a, b in zip(prices, prices[1:]))
            decreasing = all(a > b for a, b in zip(prices, prices[1:]))
            return increasing or decreasing

        if not monotonic(bid_prices) or not monotonic(ask_prices):
            valid = False
        if len(set(bid_prices)) != len(bid_prices) \
                or len(set(ask_prices)) != len(ask_prices):
            valid = False
        best_bid = max(bid_prices) if bid_prices else None
        best_ask = min(ask_prices) if ask_prices else None
        if best_bid is not None and best_ask is not None and best_bid >= best_ask:
            valid = False
        if not valid:
            self.integrity_violations += 1
            raise BookIntegrityError(
                "book snapshot violates best bid/ask or level sort order")
        try:
            epoch, seq = self._nex_epoch_seq(payload, "book snapshot")
        except BookIntegrityError:
            self.integrity_violations += 1
            raise
        hash_value = payload.get("hash")
        self._log_empty_hash(hash_value, "snapshot", asset_id, epoch, seq)
        # Canonicalize regardless of the venue's worst-to-best ordering.
        self._books[asset_id] = {
            "bids": {price: size for price, size in bids if size > 0.0},
            "asks": {price: size for price, size in asks if size > 0.0},
        }
        self._meta[asset_id] = {
            "epoch": epoch, "seq": seq,
            "hash": hash_value if isinstance(hash_value, str)
            and hash_value.strip() else None,
        }
        self._latest_epoch, self._latest_seq = epoch, seq

    def apply_price_change(self, payload: Mapping[str, Any]) -> None:
        changes = payload.get("price_changes") if isinstance(payload, Mapping) else None
        if not isinstance(changes, list):
            raise BookIntegrityError("price_change requires price_changes list")
        for change in changes:
            if not isinstance(change, dict):
                raise BookIntegrityError("price change entry must be an object")
            asset_id = change.get("asset_id")
            if not isinstance(asset_id, str) or not asset_id:
                raise BookIntegrityError("price change missing asset_id")
            # STRICT FILTER: mirrored opposite-token updates never touch a book
            # that was not explicitly subscribed for this window.
            if asset_id not in self.subscribed_assets:
                self.ignored_asset_updates += 1
                continue
            side = change.get("side")
            side_u = side.upper() if isinstance(side, str) else ""
            if side_u not in ("BUY", "SELL"):
                raise BookIntegrityError("price change has invalid side")
            price, size = _level(change, "price_change")
            epoch, seq = self._nex_epoch_seq(change, "price change")
            meta = self._meta.get(asset_id)
            if meta is None or asset_id not in self._books:
                raise BookSequenceError(
                    "delta_before_snapshot", asset_id, payload=change,
                    got_epoch=epoch, got_seq=seq)
            current_epoch = meta.get("epoch")
            current_seq = meta.get("seq")
            if epoch != current_epoch:
                raise BookSequenceError(
                    "epoch_rollover", asset_id, payload=change,
                    expected_epoch=current_epoch,
                    expected_seq=(current_seq + 1
                                  if isinstance(current_seq, int) else None),
                    got_epoch=epoch, got_seq=seq)
            if not isinstance(current_seq, int) or seq != current_seq + 1:
                raise BookSequenceError(
                    "seq_gap", asset_id, payload=change,
                    expected_epoch=current_epoch,
                    expected_seq=(current_seq + 1
                                  if isinstance(current_seq, int) else None),
                    got_epoch=epoch, got_seq=seq)
            hash_value = change.get("hash")
            self._log_empty_hash(hash_value, "price_change", asset_id, epoch, seq)
            book = self._books.get(asset_id)
            if book is None:
                raise BookSequenceError(
                    "delta_before_snapshot", asset_id, payload=change,
                    got_epoch=epoch, got_seq=seq)
            before_bid = self.best_bid(asset_id)
            before_ask = self.best_ask(asset_id)
            target = book["bids" if side_u == "BUY" else "asks"]
            had_price = price in target
            old_size = target.get(price)
            if size == 0.0:
                target.pop(price, None)
            else:
                target[price] = size
            after_bid = self.best_bid(asset_id)
            after_ask = self.best_ask(asset_id)
            if after_bid is not None and after_ask is not None \
                    and after_bid >= after_ask:
                # Roll back the offending delta; the window must resync from a
                # fresh snapshot and seq must not advance.
                if had_price:
                    assert old_size is not None
                    target[price] = old_size
                else:
                    target.pop(price, None)
                self.integrity_violations += 1
                diagnostics = {
                    "asset_id": asset_id,
                    "side": side_u,
                    "price": price,
                    "size": size,
                    "epoch": epoch,
                    "seq": seq,
                    "hash": hash_value,
                    "before_best_bid": before_bid,
                    "before_best_ask": before_ask,
                    "after_best_bid": after_bid,
                    "after_best_ask": after_ask,
                    "delta": dict(change),
                }
                raise CrossedBookError(diagnostics)
            meta["seq"] = seq
            meta["hash"] = hash_value if isinstance(hash_value, str) \
                and hash_value.strip() else None
            self._latest_epoch, self._latest_seq = epoch, seq

    def best_bid(self, asset_id: str) -> float | None:
        bids = self._books.get(asset_id, {}).get("bids", {})
        return max(bids) if bids else None

    def best_ask(self, asset_id: str) -> float | None:
        asks = self._books.get(asset_id, {}).get("asks", {})
        return min(asks) if asks else None

    def midpoint(self, asset_id: str) -> float | None:
        bid, ask = self.best_bid(asset_id), self.best_ask(asset_id)
        return (bid + ask) / 2.0 if bid is not None and ask is not None else None

    def levels(self, asset_id: str) -> dict[str, tuple[tuple[float, float], ...]]:
        book = self._books.get(asset_id)
        if book is None:
            return {"bids": (), "asks": ()}
        return {
            "bids": tuple(sorted(book["bids"].items(), reverse=True)),
            "asks": tuple(sorted(book["asks"].items())),
        }

    def two_sided(self, asset_id: str) -> bool:
        return self.best_bid(asset_id) is not None and self.best_ask(asset_id) is not None


class PriceToBeatTracker:
    """Tracks Gamma eventMetadata without stalling a live window at t=0."""

    def __init__(self) -> None:
        self.price_to_beat: float | None = None
        self.final_price: float | None = None
        self.backfilled = False
        self.updated_at: datetime | None = None

    @property
    def awaiting(self) -> bool:
        return self.price_to_beat is None

    def update(self, payload: Mapping[str, Any] | None, at: Any) -> "PriceToBeatTracker":
        timestamp = _aware(at, "at")
        if payload is None:
            return self
        if not isinstance(payload, Mapping):
            raise ValueError("priceToBeat payload must be an object")
        raw_k = payload.get("priceToBeat")
        raw_final = payload.get("finalPrice")
        if raw_k is not None:
            value = _finite(raw_k, "priceToBeat")
            if value <= 0.0:
                raise ValueError("priceToBeat must be positive")
            if self.price_to_beat is None:
                self.backfilled = True
            self.price_to_beat = value
        if raw_final is not None:
            value = _finite(raw_final, "finalPrice")
            if value <= 0.0:
                raise ValueError("finalPrice must be positive")
            self.final_price = value
        self.updated_at = timestamp
        return self

    @property
    def outcome(self) -> str | None:
        if self.price_to_beat is None or self.final_price is None:
            return None
        # Equality resolves Up, matching the frozen settlement convention.
        return "up" if self.final_price >= self.price_to_beat else "down"


class WindowState(str, Enum):
    READY = "READY"
    RESYNCING = "RESYNCING"
    ACTIVE = "ACTIVE"
    SETTLED = "SETTLED"
    SUPERSEDED = "SUPERSEDED"
    INVALID = "INVALID"


def _fee_schedule(candidate: MarketCandidate) -> FeeSchedule:
    reasons: list[str] = []
    rate = candidate.fee_rate
    exponent = candidate.fee_exponent
    taker_only = candidate.fee_taker_only
    if candidate.fees_enabled is not True:
        reasons.append("fees_enabled_not_true")
    if rate is None or not 0.0 <= rate <= 1.0:
        reasons.append("fee_rate_invalid")
    if exponent is None or exponent <= 0.0:
        reasons.append("fee_exponent_invalid")
    if not isinstance(taker_only, bool):
        reasons.append("fee_taker_only_invalid")
    return FeeSchedule(
        fees_enabled=candidate.fees_enabled,
        rate=rate,
        exponent=exponent,
        taker_only=taker_only,
        rebate_rate=candidate.fee_rebate_rate,
        verified=not reasons,
        reasons=tuple(dict.fromkeys(reasons)),
    )


class PaperLiveWindow:
    """One rolling 5-minute window with independent Engine A/B paper brokers."""

    def __init__(
        self, candidate: MarketCandidate, *,
        markout_horizons: Sequence[int] = (1, 5, 30),
        broker_config: BrokerConfig | None = None,
    ) -> None:
        if not isinstance(candidate, MarketCandidate):
            raise ValueError("candidate must be MarketCandidate")
        if candidate.up_token_id is None or candidate.down_token_id is None:
            raise ValueError("candidate must have verified Up/Down tokens")
        self.candidate = candidate
        self.window_id = candidate.condition_id or candidate.slug
        self.subscribed_assets = frozenset({
            candidate.up_token_id, candidate.down_token_id,
        })
        self.book = LiveBook(self.subscribed_assets)
        self.price_to_beat_tracker = PriceToBeatTracker()
        self.state = WindowState.READY
        self.outcome: str | None = None
        self.last_known_epoch: str | None = None
        self.last_known_seq: int | None = None
        self.transition_reason: str | None = None
        self.markout_horizons = tuple(markout_horizons)
        self._broker_config = broker_config or BrokerConfig()
        self._fee = _fee_schedule(candidate)
        self._brokers = {
            (engine, role): PaperBroker(
                engine=engine,
                config=self._broker_config,
                fee_schedule=self._fee,
                model_version=f"paper-live-window-{role}-v1",
            )
            for engine in ("A", "B") for role in ("maker", "taker")
        }
        self.created_at = _CLOCK()

    @property
    def price_to_beat(self) -> float | None:
        return self.price_to_beat_tracker.price_to_beat

    @property
    def fee_schedule(self) -> FeeSchedule:
        return self._fee

    @property
    def up_token(self) -> str:
        assert self.candidate.up_token_id is not None
        return self.candidate.up_token_id

    @property
    def down_token(self) -> str:
        assert self.candidate.down_token_id is not None
        return self.candidate.down_token_id

    def broker_for(self, engine: str, role: str = "maker") -> PaperBroker:
        key = (engine, role)
        if key not in self._brokers:
            raise ValueError(f"unknown engine/role: {engine!r}/{role!r}")
        return self._brokers[key]

    def on_gamma_metadata(self, payload: Mapping[str, Any] | None,
                          at: Any) -> None:
        self.price_to_beat_tracker.update(payload, at)
        outcome = self.price_to_beat_tracker.outcome
        if outcome is not None:
            self.outcome = outcome
            self.state = WindowState.SETTLED

    def on_market_outcome(self, outcome: str, at: Any) -> None:
        if outcome not in ("up", "down"):
            raise ValueError("outcome must be up or down")
        _aware(at, "at")
        self.outcome = outcome
        self.state = WindowState.SETTLED

    def note_book_metadata(self, epoch: str | None,
                           seq: int | None) -> None:
        if epoch is not None:
            self.last_known_epoch = epoch
        if seq is not None:
            self.last_known_seq = seq

    def on_book_snapshot(
        self, asset_id: str, bids: Iterable[tuple[float, float]],
        asks: Iterable[tuple[float, float]], at: Any, *,
        epoch: str | None = None, seq: int | None = None,
        hash_value: str | None = None,
    ) -> None:
        _aware(at, "at")
        payload = {
            "asset_id": asset_id,
            "epoch": "synthetic" if epoch is None else epoch,
            "seq": 0 if seq is None else seq,
            "hash": "" if hash_value is None else hash_value,
            "bids": [{"price": str(p), "size": str(s)} for p, s in bids],
            "asks": [{"price": str(p), "size": str(s)} for p, s in asks],
        }
        self.book.apply_snapshot(payload)
        self.note_book_metadata(*self.book.latest_epoch_seq())
        if self.state in (WindowState.READY, WindowState.RESYNCING) \
                and self.book.two_sided(self.up_token) \
                and self.book.two_sided(self.down_token):
            self.state = WindowState.ACTIVE

    def roll_to(self, candidate: MarketCandidate, at: Any) -> "PaperLiveWindow":
        timestamp = _aware(at, "at")
        for broker in self._brokers.values():
            for order in list(broker.active_orders):
                broker.cancel(order.order_id, at=timestamp,
                              reason="window_rollover")
        self.state = WindowState.SUPERSEDED
        new_window = PaperLiveWindow(
            candidate, markout_horizons=self.markout_horizons,
            broker_config=self._broker_config,
        )
        # A boundary is a clean resync: no old book or queue state survives,
        # and the new window is not tradable until both fresh snapshots exist.
        new_window.state = WindowState.RESYNCING
        return new_window

    def status(self) -> dict[str, Any]:
        return {
            "window_id": self.window_id,
            "slug": self.candidate.slug,
            "state": self.state.value,
            "up_token_id": self.up_token,
            "down_token_id": self.down_token,
            "price_to_beat": self.price_to_beat,
            "final_price": self.price_to_beat_tracker.final_price,
            "price_to_beat_source": (
                "gamma_eventMetadata.priceToBeat"
                if self.price_to_beat is not None else None
            ),
            "outcome": self.outcome,
            "transition_reason": self.transition_reason,
            "latest_epoch": self.last_known_epoch,
            "latest_seq": self.last_known_seq,
            "best_bid_up": self.book.best_bid(self.up_token),
            "best_ask_up": self.book.best_ask(self.up_token),
            "best_bid_down": self.book.best_bid(self.down_token),
            "best_ask_down": self.book.best_ask(self.down_token),
        }


@dataclass(frozen=True)
class MarkoutRecord:
    fill_id: str
    engine: str
    token_id: str
    fill_price: float
    side: str
    shares: float
    markouts: dict[str, float]
    adverse_selection: bool
    settled_at: datetime | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "fill_id": self.fill_id,
            "engine": self.engine,
            "token_id": self.token_id,
            "fill_price": self.fill_price,
            "side": self.side,
            "shares": self.shares,
            "markouts": dict(self.markouts),
            "adverse_selection": self.adverse_selection,
            "settled_at": format_utc(self.settled_at) if self.settled_at else None,
        }


class MarkoutScheduler:
    """Schedules +1s/+5s/+30s and settlement markouts for paper fills."""

    def __init__(self, horizons: Sequence[int] = (1, 5, 30)) -> None:
        normalized = tuple(sorted({int(h) for h in horizons if int(h) > 0}))
        if not normalized:
            raise ValueError("horizons must be nonempty positive integers")
        self.horizons = normalized
        self._fill_counter = 0
        self._fills: dict[str, dict[str, Any]] = {}
        self._pending: dict[str, set[int]] = {}
        self._markouts: dict[str, dict[str, float]] = {}

    def schedule(
        self, *, engine: str, token_id: str, fill_time: Any,
        fill_price: float, side: str, shares: float,
    ) -> str:
        if engine not in ("A", "B"):
            raise ValueError("engine must be A or B")
        if side not in ("BUY", "SELL"):
            raise ValueError("side must be BUY or SELL")
        price = _finite(fill_price, "fill_price")
        if price < 0.0 or price > 1.0:
            raise ValueError("fill_price must be in [0, 1]")
        if _finite(shares, "shares") <= 0.0:
            raise ValueError("shares must be positive")
        self._fill_counter += 1
        fill_id = f"{engine}-markout-{self._fill_counter:06d}"
        self._fills[fill_id] = {
            "engine": engine, "token_id": token_id,
            "fill_time": _aware(fill_time, "fill_time"),
            "fill_price": price, "side": side, "shares": float(shares),
        }
        self._pending[fill_id] = set(self.horizons)
        self._markouts[fill_id] = {}
        return fill_id

    def pending(self, fill_id: str) -> tuple[int, ...]:
        return tuple(sorted(self._pending.get(fill_id, set())))

    def observe(
        self, at: Any, mids: Mapping[str, float | None],
    ) -> tuple[tuple[str, int, float], ...]:
        timestamp = _aware(at, "at")
        if not isinstance(mids, Mapping):
            raise ValueError("mids must be a mapping")
        emitted: list[tuple[str, int, float]] = []
        for fill_id, pending in list(self._pending.items()):
            fill = self._fills[fill_id]
            for horizon in sorted(pending):
                due = fill["fill_time"] + timedelta(seconds=horizon)
                if due > timestamp:
                    continue
                mid = mids.get(fill["token_id"])
                if mid is None:
                    continue
                mid_value = _finite(mid, "mid")
                if mid_value < 0.0 or mid_value > 1.0:
                    raise ValueError("mid must be in [0, 1]")
                markout = (mid_value - fill["fill_price"]) \
                    if fill["side"] == "BUY" else (fill["fill_price"] - mid_value)
                self._markouts[fill_id][horizon] = markout
                emitted.append((fill_id, horizon, markout))
                pending.discard(horizon)
        return tuple(emitted)

    def settle(self, fill_id: str, *, payout: float, at: Any) -> MarkoutRecord:
        if fill_id not in self._fills:
            raise ValueError(f"unknown fill: {fill_id!r}")
        payout_v = _finite(payout, "payout")
        if payout_v < 0.0 or payout_v > 1.0:
            raise ValueError("payout must be in [0, 1]")
        fill = self._fills[fill_id]
        settlement = (payout_v - fill["fill_price"]) \
            if fill["side"] == "BUY" else (fill["fill_price"] - payout_v)
        markouts = {**self._markouts.get(fill_id, {}), "settlement": settlement}
        self._pending[fill_id] = set()
        return MarkoutRecord(
            fill_id=fill_id, engine=fill["engine"], token_id=fill["token_id"],
            fill_price=fill["fill_price"], side=fill["side"],
            shares=fill["shares"], markouts=markouts,
            adverse_selection=any(value < 0.0 for value in markouts.values()),
            settled_at=_aware(at, "at"),
        )


@dataclass(frozen=True)
class RecorderStatus:
    pid: int | None
    alive: bool


def _default_process_lister(pid: int) -> str:
    result = subprocess.run(
        ["ps", "-p", str(pid), "-o", "pid="],
        capture_output=True, text=True, timeout=2.0, check=False,
    )
    return result.stdout


class RecorderProbe:
    """Read-only recorder PID inspection: never signals, stops, or restarts it."""

    def __init__(self, pid_file: str | Path,
                 process_lister: Callable[[int], str] = _default_process_lister):
        self.pid_file = Path(pid_file)
        self._process_lister = process_lister

    def check(self) -> RecorderStatus:
        if not self.pid_file.is_file():
            return RecorderStatus(None, False)
        text = self.pid_file.read_text(encoding="utf-8").strip()
        try:
            pid = int(text)
        except ValueError:
            return RecorderStatus(None, False)
        if pid <= 0:
            return RecorderStatus(None, False)
        output = self._process_lister(pid)
        alive = bool(output.strip()) and str(pid) in output.split()
        return RecorderStatus(pid, alive)


class TwapWindow:
    """Deterministic rolling time-weighted average of public spot mids."""

    def __init__(self, window_seconds: float, retention_seconds: float = 180.0) -> None:
        self.window_seconds = _positive(window_seconds, "window_seconds")
        self.retention_seconds = _positive(retention_seconds, "retention_seconds")
        if self.retention_seconds < self.window_seconds:
            raise ValueError("retention must cover the TWAP window")
        self._points: list[tuple[datetime, float, str]] = []

    def add(self, timestamp: Any, price: float, source: str) -> None:
        at = _aware(timestamp, "timestamp")
        value = _finite(price, "price")
        if value <= 0.0:
            raise ValueError("price must be positive")
        if not isinstance(source, str) or not source:
            raise ValueError("source must be nonempty")
        self._points.append((at, value, source))
        self._points.sort(key=lambda item: item[0])

    def _prune(self, now: datetime) -> None:
        cutoff = now - timedelta(seconds=self.retention_seconds)
        self._points = [item for item in self._points if item[0] >= cutoff]

    def history(self, now: Any, seconds: float | None = None) -> list[tuple[datetime, float, str]]:
        at = _aware(now, "now")
        span = self.window_seconds if seconds is None else _positive(seconds, "seconds")
        return [item for item in self._points
                if at - timedelta(seconds=span) <= item[0] <= at]

    def latest(self, now: Any, *, source: str | None = None) -> float | None:
        at = _aware(now, "now")
        visible = [
            item for item in self._points
            if item[0] <= at and (source is None or item[2] == source)
        ]
        return visible[-1][1] if visible else None

    def value(self, now: Any, *, source: str | None = None) -> float | None:
        at = _aware(now, "now")
        self._prune(at)
        points = [item for item in self._points
                  if item[0] <= at and (source is None or item[2] == source)]
        if source is not None:
            # A source-filtered TWAP uses the full combined timeline only for
            # ordering; missing sources are never substituted.
            points = [item for item in points if item[2] == source]
        start = at - timedelta(seconds=self.window_seconds)
        if not points:
            return None
        before = [item for item in self._points if item[0] < start]
        anchor = before[-1] if before else None
        timeline = ([(start, anchor[1], anchor[2])] if anchor else []) + [
            item for item in points if item[0] >= start
        ]
        if len(timeline) < 2:
            return timeline[-1][1] if timeline else None
        weighted = 0.0
        total = 0.0
        for (t0, v0, _), (t1, _v1, _) in zip(timeline, timeline[1:]):
            dt = (t1 - t0).total_seconds()
            if dt > 0:
                weighted += v0 * dt
                total += dt
        if total <= 0.0:
            return timeline[-1][1]
        return weighted / total


class PaperLiveRunner:
    """Async public-feed paper-live observer with isolated paper brokers."""

    def __init__(
        self,
        config: PaperLiveConfig,
        *,
        base_dir: str | Path | None = None,
        guard: HoldoutGuard | None = None,
        store: Any = None,
        discover: Callable[[datetime], list[MarketCandidate]] | None = None,
        gamma_fetcher: Callable[[str], dict[str, Any] | None] | None = None,
        feed_factory: Callable[..., Any] | None = None,
        clock: Callable[[], Any] = now_utc,
        output: Callable[[str], None] = print,
    ) -> None:
        if not isinstance(config, PaperLiveConfig):
            raise ValueError("config must be PaperLiveConfig")
        self.config = config
        self.base_dir = Path(base_dir).resolve() if base_dir is not None \
            else Path.cwd().resolve()
        self.guard = guard or HoldoutGuard.load(
            self.base_dir / "config" / "holdout.json")
        self.clock = clock
        self.output = output
        self._store_injected = store
        self.store = store
        self._discover_override = discover
        self._gamma_override = gamma_fetcher
        self._feed_factory = feed_factory
        self._stop_event: asyncio.Event | None = None
        self._clob_task: asyncio.Task[Any] | None = None
        self._spot_tasks: list[asyncio.Task[Any]] = []
        self._active: PaperLiveWindow | None = None
        self._previous: list[PaperLiveWindow] = []
        self._tracker: Any = None
        self._tracker_last_spot_ts: datetime | None = None
        self._last_book_update: dict[str, datetime] = {}
        self._spot = TwapWindow(config.proxy_window_seconds)
        self._trade_volume: dict[str, float] = {}
        self._markouts = MarkoutScheduler(config.markout_horizons_seconds)
        self._markout_records: dict[str, Any] = {}
        self._latest_decisions: dict[str, Any] = {}
        self._session_id = ""
        self._last_decision_at: datetime | None = None
        self._last_discovery_at: datetime | None = None
        self._last_status_at: datetime | None = None
        self._started_at: datetime | None = None
        self._engine_a_cfg: EngineAConfig | None = None
        self._engine_b_cfg: EngineBConfig | None = None
        self._feature_cfg: FeatureConfig | None = None
        self._last_gamma_refresh: dict[str, datetime] = {}
        self._recorded_fill_ids: set[str] = set()
        self._markout_windows: dict[str, str] = {}
        self._markout_tokens: dict[str, str] = {}
        self._markout_engines: dict[str, str] = {}
        self._markout_stats: dict[tuple[str, str], list[float]] = {}
        self._settled_markouts: set[str] = set()
        self.calibrator: FrozenCalibrator | None = None
        if config.calibrator_path is not None:
            loaded = load_frozen_calibrator(
                self._resolve(config.calibrator_path),
                config.calibrator_sha256,
                expected_source=config.calibration_source or CALIBRATION_SOURCE,
            )
            if config.calibration_mode == "frozen_validation":
                self.calibrator = loaded
        self._live_bucket_stats: dict[str, dict[int, dict[str, int]]] = {
            "A": {}, "B": {},
        }
        self._window_calibration_history: dict[str, dict[str, Any]] = {}
        self._live_buckets_counted: set[tuple[str, str]] = set()
        self._latest_calibration: dict[str, dict[str, Any]] = {}

    # ---------------------------------------------------------------- helpers
    def _resolve(self, value: str) -> Path:
        path = Path(value)
        return path if path.is_absolute() else self.base_dir / path

    def _now(self) -> datetime:
        return _aware(self.clock(), "now")

    def _received_time(self, received: Any) -> datetime:
        if isinstance(received, datetime) and received.tzinfo is not None \
                and received.utcoffset() is not None:
            return received.astimezone(timezone.utc)
        try:
            parsed = parse_utc(str(received))
            if parsed.tzinfo is not None:
                return parsed.astimezone(timezone.utc)
        except Exception:
            pass
        try:
            return self._now()
        except Exception:
            return datetime.now(timezone.utc)

    def _bucket_index(self, probability: float) -> int:
        bins = self.calibrator.probability_bins if self.calibrator is not None \
            else 5
        value = _finite(probability, "probability")
        if value < 0.0 or value > 1.0:
            raise ValueError("probability must be in [0, 1]")
        return min(int(value * bins), bins - 1)

    def _calibration_for(
        self, engine: str, probability: float | None,
    ) -> tuple[CalibrationGate, dict[str, Any]]:
        bucket = None if probability is None \
            else self._bucket_index(probability)
        if self.calibrator is not None and probability is not None:
            gate = self.calibrator.gate_for(engine, probability)
            source: str | None = self.calibrator.calibration_source
        else:
            gate = CalibrationGate(0, 0, 0.95)
            source = None
        live = (self._live_bucket_stats.get(engine, {}).get(bucket)
                if bucket is not None else None)
        context = {
            "mode": self.config.calibration_mode,
            "source": source,
            "bucket": bucket,
            "frozen_observations": gate.observations,
            "frozen_wins": gate.wins,
            "lower_bound": gate.lower_bound() if gate.observations else 0.0,
            "live_bucket_observations": live["observations"] if live else 0,
            "live_bucket_wins": live["wins"] if live else 0,
        }
        return gate, context

    def _window_record(self, window: PaperLiveWindow, now: datetime,
                       reason: str) -> dict[str, Any]:
        return {
            "window_id": window.window_id,
            "slug": window.candidate.slug,
            "condition_id": window.candidate.condition_id,
            "epoch": window.candidate.slug_epoch,
            "window_start": window.candidate.window_start,
            "close_timestamp": window.candidate.close_timestamp,
            "state": window.state.value,
            "up_token_id": window.up_token,
            "down_token_id": window.down_token,
            "price_to_beat": window.price_to_beat,
            "price_to_beat_source": (
                "gamma_eventMetadata.priceToBeat"
                if window.price_to_beat is not None else None
            ),
            "final_price": window.price_to_beat_tracker.final_price,
            "outcome": window.outcome,
            "updated_at": now,
            "transition_reason": reason,
            "latest_epoch": window.last_known_epoch,
            "latest_seq": window.last_known_seq,
        }

    def _persist_window(self, window: PaperLiveWindow, now: datetime,
                        reason: str) -> None:
        window.transition_reason = reason
        if self.store is None:
            return
        try:
            self.store.record_window(self._window_record(window, now, reason))
        except PermissionError:
            raise
        except Exception as exc:
            _logger.debug("window persistence failed: %s", exc)

    def _record_live_bucket(self, window: PaperLiveWindow) -> None:
        if window.outcome not in ("up", "down"):
            return
        history = self._window_calibration_history.get(window.window_id, {})
        won = 1 if window.outcome == "up" else 0
        for engine in ("A", "B"):
            key = (window.window_id, engine)
            if key in self._live_buckets_counted:
                continue
            entry = history.get(engine)
            if not entry:
                continue
            bucket = entry.get("bucket")
            if bucket is None:
                probability = entry.get("probability_up")
                if probability is None:
                    continue
                bucket = self._bucket_index(probability)
            if bucket is None:
                continue
            stats = self._live_bucket_stats.setdefault(engine, {}).setdefault(
                bucket, {"observations": 0, "wins": 0})
            stats["observations"] += 1
            stats["wins"] += won
            self._live_buckets_counted.add(key)

    def _live_bucket_snapshot(self) -> dict[str, dict[str, dict[str, int]]]:
        return {
            engine: {
                str(bucket): dict(counts)
                for bucket, counts in sorted(buckets.items())
            }
            for engine, buckets in self._live_bucket_stats.items()
        }

    def _recorder_status(self) -> RecorderStatus:
        return RecorderProbe(self._resolve(self.config.recorder_pid_file)).check()

    def _mids(self) -> dict[str, float | None]:
        if self._active is None:
            return {}
        return {
            self._active.up_token: self._active.book.midpoint(self._active.up_token),
            self._active.down_token: self._active.book.midpoint(self._active.down_token),
        }

    def _proxy_twap(self, now: datetime) -> float | None:
        return self._spot.value(now)

    def _strike_agreement(self, now: datetime) -> tuple[bool, str]:
        k = self._active.price_to_beat if self._active else None
        proxy = self._proxy_twap(now)
        if k is None:
            return False, "price_to_beat_pending"
        if proxy is None:
            return False, "proxy_twap_unavailable"
        if k <= 0.0:
            return False, "price_to_beat_invalid"
        if abs(proxy - k) / k <= self.config.strike_agreement_tolerance:
            return True, "spot_twap_agreement_passed"
        return False, "spot_twap_strike_disagreement"

    # ------------------------------------------------------------- lifecycle
    async def run(
        self, *, max_seconds: float | None = None,
        stop_event: asyncio.Event | None = None,
    ) -> dict[str, Any]:
        if self._stop_event is not None:
            raise RuntimeError("runner is already running")
        if max_seconds is not None:
            _positive(max_seconds, "max_seconds")
        self._stop_event = stop_event or asyncio.Event()
        self._started_at = self._now()
        self._session_id = (
            f"paper-live-{self._started_at.strftime('%Y%m%dT%H%M%SZ')}-"
            f"{uuid.uuid4().hex[:8]}"
        )
        owns_store = self.store is None
        if self.store is None:
            self.store = PaperLiveStore(
                self._resolve(self.config.sqlite_path), self.guard,
                parquet_root=self._resolve(self.config.parquet_root),
                status_jsonl=self._resolve(self.config.status_jsonl),
            )
        recorder = self._recorder_status()
        self.store.start_session(
            self._session_id, self._started_at, self.config.config_version,
            recorder_pid=recorder.pid,
        )
        deadline = self._started_at + timedelta(
            seconds=max_seconds or self.config.max_runtime_seconds)
        error: BaseException | None = None
        try:
            await self._start_spot_feeds()
            await self._refresh_discovery(initial=True)
            while not self._stop_event.is_set() and self._now() < deadline:
                now = self._now()
                try:
                    if self._last_discovery_at is None or (
                        now - self._last_discovery_at
                    ).total_seconds() >= self.config.discovery_interval_seconds:
                        await self._refresh_discovery(initial=False)
                    await self._refresh_gamma_metadata(now)
                    await self._maybe_decide(now)
                    self._observe_markouts(now)
                    self._render(now, recorder)
                    self.store.flush()
                except PermissionError:
                    raise
                except Exception as exc:
                    self._record_gap(
                        "paper_live", "loop_error",
                        f"{type(exc).__name__}: {exc}", now)
                await asyncio.sleep(min(1.0, self.config.status_refresh_seconds))
        except BaseException as exc:
            error = exc
            raise
        finally:
            self._stop_event.set()
            await self._stop_feeds()
            if self._active is not None:
                self._settle_window(self._active, self._now())
            for window in self._previous:
                self._settle_window(window, self._now())
            stopped = self._now()
            try:
                self.store.stop_session(
                    self._session_id, stopped,
                    status="error" if error is not None else "stopped",
                )
                self.store.flush()
            finally:
                if owns_store:
                    self.store.close()
                self.store = None
        return {
            "session_id": self._session_id,
            "started_at": format_utc(self._started_at),
            "stopped_at": format_utc(self._now()),
            "recorder_pid": recorder.pid,
            "recorder_alive": recorder.alive,
            "paper_only": True,
            "calibration_mode": self.config.calibration_mode,
            "calibration_source": (
                self.calibrator.calibration_source
                if self.calibrator is not None else None),
            "calibrator_sha256": (
                self.calibrator.artifact_sha256
                if self.calibrator is not None else None),
            "live_bucket_stats": self._live_bucket_snapshot(),
        }

    async def _stop_feeds(self) -> None:
        if self._clob_task is not None:
            self._clob_task.cancel()
            try:
                await self._clob_task
            except (asyncio.CancelledError, Exception):
                pass
            self._clob_task = None
        for task in self._spot_tasks:
            task.cancel()
        if self._spot_tasks:
            await asyncio.gather(*self._spot_tasks, return_exceptions=True)
        self._spot_tasks = []
        # Give websocket transports a tick to close before the loop shuts down.
        await asyncio.sleep(1.0)

    # ------------------------------------------------------------- discovery
    def _default_discover(self, now: datetime) -> list[MarketCandidate]:
        import httpx

        with httpx.Client(timeout=10.0, follow_redirects=True) as client:
            return discover_active_markets(
                client, self.config.endpoints.gamma_events_url, now=now,
                lookback=1, lookahead=2,
            )

    async def _discover(self, now: datetime) -> list[MarketCandidate]:
        if self._discover_override is None:
            return await asyncio.to_thread(self._default_discover, now)
        result = self._discover_override(now)
        if hasattr(result, "__await__"):
            result = await result
        return list(result)

    async def _refresh_discovery(self, *, initial: bool) -> None:
        now = self._now()
        self._last_discovery_at = now
        try:
            candidates = await self._discover(now)
        except PermissionError:
            raise
        except Exception as exc:
            self._record_gap(
                "gamma", "discovery_error", f"{type(exc).__name__}: {exc}", now)
            return
        usable = [
            candidate for candidate in candidates
            if candidate.is_subscribable(now)
            and candidate.up_token_id and candidate.down_token_id
            and candidate.close_timestamp is not None
            and candidate.window_start is not None
        ]
        if not usable:
            return
        usable.sort(key=lambda c: (c.window_start, c.slug))
        current = next(
            (c for c in usable if c.window_start <= now < c.close_timestamp),
            None,
        )
        if current is None:
            current = next((c for c in usable if c.close_timestamp > now), None)
        if current is None:
            return
        if self._active is None or (
            self._active.candidate.condition_id != current.condition_id
        ):
            await self._switch_to(current, now)
        else:
            self._active.candidate = current
        metadata = current.raw_event.get("eventMetadata") \
            if isinstance(current.raw_event, dict) else None
        if isinstance(metadata, dict):
            before_strike = self._active.price_to_beat
            self._active.on_gamma_metadata(metadata, now)
            if self._active.outcome is not None:
                self._settle_window(self._active, now)
            elif self._active.price_to_beat != before_strike:
                self._persist_window(self._active, now, "gamma_metadata_update")
            if self._active.price_to_beat is not None and self._tracker is None:
                self._ensure_tracker(now)

    async def _switch_to(self, candidate: MarketCandidate, now: datetime) -> None:
        reason = "window_opened"
        if self._active is not None:
            old = self._active
            new = old.roll_to(candidate, now)
            self._previous.append(old)
            self._persist_window(old, now, "window_rollover")
            reason = "window_rollover"
        else:
            new = PaperLiveWindow(
                candidate,
                markout_horizons=self.config.markout_horizons_seconds,
                broker_config=self.config.broker_config(),
            )
            new.state = WindowState.RESYNCING
        self._active = new
        self._tracker = None
        self._tracker_last_spot_ts = None
        self._last_book_update = {}
        self._trade_volume = {}
        self._latest_decisions = {}
        self._latest_calibration = {}
        await self._restart_clob(new.subscribed_assets)
        self._persist_window(new, now, reason)

    # ----------------------------------------------------------------- feeds
    def _factory(self) -> Callable[..., Any]:
        return self._feed_factory or FeedClient

    async def _start_spot_feeds(self) -> None:
        assert self._stop_event is not None
        factory = self._factory()
        binance = factory(
            name="binance", url=self.config.endpoints.binance_ws,
            on_message=self._on_binance, on_gap=self._on_gap,
            subscribe=None, stall_seconds=30.0,
            reconnect_base_seconds=1.0, reconnect_max_seconds=30.0,
            clock=self.clock,
        )
        coinbase = factory(
            name="coinbase", url=self.config.endpoints.coinbase_ws,
            on_message=self._on_coinbase, on_gap=self._on_gap,
            subscribe=[{
                "type": "subscribe", "product_ids": ["BTC-USD"],
                "channels": ["ticker"],
            }],
            stall_seconds=30.0, reconnect_base_seconds=1.0,
            reconnect_max_seconds=30.0, clock=self.clock,
        )
        self._spot_tasks = [
            asyncio.create_task(binance.run(self._stop_event), name="paper-live-binance"),
            asyncio.create_task(coinbase.run(self._stop_event), name="paper-live-coinbase"),
        ]

    async def _restart_clob(self, assets: Iterable[str]) -> None:
        assert self._stop_event is not None
        if self._clob_task is not None:
            self._clob_task.cancel()
            try:
                await self._clob_task
            except (asyncio.CancelledError, Exception):
                pass
            self._clob_task = None
        asset_ids = sorted(set(assets))
        if not asset_ids:
            return
        client = self._factory()(
            name="polymarket", url=self.config.endpoints.polymarket_clob_ws,
            on_message=self._on_clob_message, on_gap=self._on_gap,
            subscribe=[{"assets_ids": asset_ids, "type": "market"}],
            stall_seconds=30.0, reconnect_base_seconds=1.0,
            reconnect_max_seconds=30.0,
            ping_interval=self.config.clob_ping_interval_seconds,
            ping_timeout=self.config.clob_ping_timeout_seconds,
            clock=self.clock,
        )
        self._clob_task = asyncio.create_task(
            client.run(self._stop_event), name="paper-live-clob")

    async def _on_gap(self, kind: str, detail: str, received: Any) -> None:
        if self.store is not None:
            try:
                self.store.record_gap("paper_live", kind, detail, received)
            except PermissionError:
                raise
            except Exception:
                pass
        if self._active is not None and kind in _RESYNC_GAP_KINDS:
            # A gap invalidates the aggregate book until fresh snapshots.
            window = self._active
            window.state = WindowState.RESYNCING
            window.book = LiveBook(window.subscribed_assets)
            reason = f"gap:{kind}:{detail[:200]}"
            window.transition_reason = reason
            self._persist_window(window, self._received_time(received), reason)

    @staticmethod
    def _json_payload(payload: Any) -> Any:
        if isinstance(payload, (bytes, bytearray)):
            payload = bytes(payload).decode("utf-8", errors="replace")
        if isinstance(payload, str):
            try:
                return json.loads(payload)
            except json.JSONDecodeError:
                return None
        return payload

    async def _on_binance(self, payload: Any, received: Any,
                          flags: tuple[str, ...]) -> None:
        data = self._json_payload(payload)
        if isinstance(data, dict) and isinstance(data.get("data"), dict):
            data = data["data"]
        if not isinstance(data, dict):
            return
        try:
            if data.get("b") is not None and data.get("a") is not None:
                price = (float(data["b"]) + float(data["a"])) / 2.0
            elif data.get("p") is not None:
                price = float(data["p"])
            else:
                return
        except (TypeError, ValueError):
            return
        if math.isfinite(price) and price > 0.0:
            self._spot.add(received, price, "binance")

    async def _on_coinbase(self, payload: Any, received: Any,
                           flags: tuple[str, ...]) -> None:
        data = self._json_payload(payload)
        if not isinstance(data, dict) or data.get("type") != "ticker":
            return
        try:
            if data.get("best_bid") is not None and data.get("best_ask") is not None:
                price = (float(data["best_bid"]) + float(data["best_ask"])) / 2.0
            elif data.get("price") is not None:
                price = float(data["price"])
            else:
                return
        except (TypeError, ValueError):
            return
        if math.isfinite(price) and price > 0.0:
            self._spot.add(received, price, "coinbase")

    async def _on_clob_message(self, payload: Any, received: Any,
                               flags: tuple[str, ...]) -> None:
        window = self._active
        if window is None:
            return
        parsed = self._json_payload(payload)
        if parsed is None:
            return
        frames = parsed if isinstance(parsed, list) else [parsed]
        for frame in frames:
            if not isinstance(frame, dict):
                continue
            event_type = frame.get("event_type")
            if event_type == "book":
                asset = frame.get("asset_id")
                if asset not in window.subscribed_assets:
                    continue
                bids = frame.get("bids")
                asks = frame.get("asks")
                if not isinstance(bids, list) or not isinstance(asks, list):
                    continue
                before_state = window.state
                try:
                    bid_levels = [(float(x["price"]), float(x["size"]))
                                  for x in bids if isinstance(x, dict)]
                    ask_levels = [(float(x["price"]), float(x["size"]))
                                  for x in asks if isinstance(x, dict)]
                    window.on_book_snapshot(
                        asset, bid_levels, ask_levels, received,
                        epoch=frame.get("epoch"), seq=frame.get("seq"),
                        hash_value=frame.get("hash"))
                except (BookIntegrityError, TypeError, ValueError) as exc:
                    await self._on_gap(
                        "book_integrity",
                        f"invalid snapshot for {asset}: {exc}", received)
                    return
                self._last_book_update[asset] = received
                if before_state is not WindowState.ACTIVE \
                        and window.state is WindowState.ACTIVE:
                    self._persist_window(
                        window, self._received_time(received),
                        "fresh_two_sided_snapshots")
            elif event_type == "price_change":
                try:
                    window.book.apply_price_change(frame)
                except BookSequenceError as exc:
                    await self._on_gap("book_sequence", str(exc), received)
                    return
                except CrossedBookError as exc:
                    diagnostics_json = json.dumps(
                        exc.diagnostics, sort_keys=True, separators=(",", ":"))
                    _logger.warning(
                        "crossed delta forced RESYNCING: %s", diagnostics_json)
                    await self._on_gap(
                        "crossed_delta", diagnostics_json, received)
                    return
                except BookIntegrityError as exc:
                    await self._on_gap(
                        "book_integrity", f"invalid price change: {exc}",
                        received)
                    return
                window.note_book_metadata(*window.book.latest_epoch_seq())
                for change in frame.get("price_changes") or []:
                    if isinstance(change, dict) and isinstance(change.get("asset_id"), str):
                        self._last_book_update[change["asset_id"]] = received
            elif event_type == "last_trade_price":
                self._on_live_trade(frame, received)
            elif event_type == "tick_size_change":
                # Per-market tick is fetched from Gamma; a live change is logged
                # as a gap so stale sizing is never silently used.
                await self._on_gap(
                    "tick_size_change",
                    f"{frame.get('old_tick_size')}->{frame.get('new_tick_size')}",
                    received)
        self._observe_markouts(self._now())

    def _on_live_trade(self, frame: Mapping[str, Any], received: datetime) -> None:
        window = self._active
        if window is None:
            return
        asset = frame.get("asset_id")
        if asset not in window.subscribed_assets:
            return
        try:
            price = float(frame.get("price"))
            size = float(frame.get("size"))
        except (TypeError, ValueError):
            return
        if not (0.0 <= price <= 1.0) or size <= 0.0:
            return
        side = frame.get("side")
        aggressor = side.upper() if isinstance(side, str) and side.upper() in (
            "BUY", "SELL") else (
                "BUY" if window.book.best_ask(asset) is not None
                and price >= window.book.best_ask(asset) else "SELL"
            )
        if asset == window.up_token:
            self._trade_volume[window.window_id] = (
                self._trade_volume.get(window.window_id, 0.0) + size
            )
            if self._tracker is not None:
                self._tracker.add_trade(
                    received, price, size, side=aggressor, token_id=asset)
        for engine in ("A", "B"):
            broker = window.broker_for(engine)
            for order in list(broker.active_orders):
                broker.observe_trade(
                    received, price=price, size=size, aggressor=aggressor,
                    trade_through=(
                        price < order.limit_price if order.side == "BUY"
                        else price > order.limit_price
                    ),
                )
        self._schedule_new_fills(received)

    # ------------------------------------------------------------- decisions
    def _feature_config(self) -> FeatureConfig:
        if self._feature_cfg is None:
            path = self.base_dir / "config" / "v2" / "features.json"
            self._feature_cfg = load_feature_config(path) if path.is_file() \
                else FeatureConfig()
        return self._feature_cfg

    def _engine_configs(self) -> tuple[EngineAConfig, EngineBConfig]:
        if self._engine_a_cfg is None:
            path = self.base_dir / "config" / "v2" / "engine_a.json"
            self._engine_a_cfg = load_engine_a_config(path) if path.is_file() \
                else EngineAConfig()
        if self._engine_b_cfg is None:
            path = self.base_dir / "config" / "v2" / "engine_b.json"
            self._engine_b_cfg = load_engine_b_config(path) if path.is_file() \
                else EngineBConfig()
        return self._engine_a_cfg, self._engine_b_cfg

    def _selected_engine_configs(self) -> tuple[EngineAConfig, EngineBConfig]:
        engine_a_cfg, engine_b_cfg = self._engine_configs()
        if self.calibrator is not None:
            engine_a_cfg = replace(
                engine_a_cfg, ladder_step=self.calibrator.engine_a_step,
                calibration_min_observations=self.calibrator.min_observations,
                calibration_confidence=self.calibrator.confidence,
            )
            variant = self.calibrator.engine_b_variant
            engine_b_cfg = replace(
                engine_b_cfg,
                tail_mode=variant["tail_mode"],
                tail_volatility_multiplier=variant["multiplier"],
                student_t_df=variant["df"],
                calibration_min_observations=self.calibrator.min_observations,
                calibration_confidence=self.calibrator.confidence,
            )
        return engine_a_cfg, engine_b_cfg

    def _ensure_tracker(self, now: datetime) -> None:
        window = self._active
        if window is None or window.price_to_beat is None or self._tracker is not None:
            return
        self._tracker = FeatureTracker(
            config=self._feature_config(),
            market_id=window.candidate.condition_id or window.window_id,
            window_start=window.candidate.window_start,
            close_timestamp=window.candidate.close_timestamp,
            strike=window.price_to_beat,
            equality_resolves_up=True,
            reference_role="proxy_shadow",
        )
        self._tracker_last_spot_ts = None
        self._feed_tracker_spots(now)

    def _feed_tracker_spots(self, now: datetime) -> None:
        if self._tracker is None or self._active is None:
            return
        points = self._spot.history(
            now, seconds=self.config.proxy_window_seconds + 60.0)
        for timestamp, price, _source in points:
            if self._tracker_last_spot_ts is not None \
                    and timestamp <= self._tracker_last_spot_ts:
                continue
            if timestamp < self._active.candidate.window_start - timedelta(
                seconds=120
            ):
                continue
            # The proxy is always labelled as the proxy; it is never Chainlink.
            self._tracker.add_spot(
                timestamp, price, source=PROXY_SHADOW_SOURCE,
                received_timestamp=timestamp,
            )
            self._tracker_last_spot_ts = timestamp

    def _quotes(self) -> MarketQuotes | None:
        window = self._active
        if window is None:
            return None
        up_bid = window.book.best_bid(window.up_token)
        up_ask = window.book.best_ask(window.up_token)
        down_bid = window.book.best_bid(window.down_token)
        down_ask = window.book.best_ask(window.down_token)
        if None in (up_bid, up_ask, down_bid, down_ask):
            return None
        up_levels = window.book.levels(window.up_token)
        down_levels = window.book.levels(window.down_token)
        tick = self._active.candidate.tick_size or 0.01
        minimum = self._active.candidate.min_order_size or 5.0
        return MarketQuotes(
            market_id=window.candidate.condition_id or window.window_id,
            up=TokenQuote(window.up_token, up_bid, up_ask,
                          up_levels["bids"][0][1] if up_levels["bids"] else 0.0,
                          up_levels["asks"][0][1] if up_levels["asks"] else 0.0),
            down=TokenQuote(window.down_token, down_bid, down_ask,
                            down_levels["bids"][0][1] if down_levels["bids"] else 0.0,
                            down_levels["asks"][0][1] if down_levels["asks"] else 0.0),
            tick_size=tick,
            min_order_size=minimum,
        )

    async def _maybe_decide(self, now: datetime) -> None:
        window = self._active
        if window is None or window.state is not WindowState.ACTIVE:
            return
        if self._last_decision_at is not None and (
            now - self._last_decision_at
        ).total_seconds() < self.config.decision_interval_seconds:
            return
        self._ensure_tracker(now)
        if self._tracker is None:
            return
        self._feed_tracker_spots(now)
        quotes = self._quotes()
        if quotes is None:
            return
        up_levels = window.book.levels(window.up_token)
        up_ts = self._last_book_update.get(window.up_token, now)
        self._tracker.add_book(
            up_levels["bids"], up_levels["asks"],
            timestamp=up_ts, received_timestamp=up_ts,
        )
        snapshot = self._tracker.snapshot(now, token_id=window.up_token)
        agreement, agreement_reason = self._strike_agreement(now)
        queue = (
            (quotes.up.bid_size + quotes.down.bid_size) / 2.0
            * self.config.queue_fraction
            + self.config.cancellation_uncertainty_shares
        )
        try:
            from .full_analysis import raw_maker_fill_probability
            raw_fill_probability = raw_maker_fill_probability(
                recent_trade_volume=self._trade_volume.get(window.window_id, 0.0),
                queue_ahead=queue,
                min_order_size=quotes.min_order_size,
                horizon_seconds=30.0,
                observation_seconds=max(
                    (now - window.candidate.window_start).total_seconds(), 1.0),
            )
            fill_probability = (
                self.calibrator.calibrate_fill_probability(raw_fill_probability)
                if self.calibrator is not None else raw_fill_probability
            )
        except Exception:
            fill_probability = 0.0
        engine_a_cfg, engine_b_cfg = self._selected_engine_configs()
        engine_a = EngineA(engine_a_cfg, fee_schedule=window.fee_schedule)
        engine_b = EngineB(engine_b_cfg, fee_schedule=window.fee_schedule)
        probability_a = (
            snapshot.midpoint if engine_a_cfg.ladder_step == "A0"
            else snapshot.b1_probability_up
        )
        if snapshot.b1_probability_up is not None \
                and snapshot.b1_z is not None:
            probability_b = engine_b._tail_probability(
                snapshot.b1_probability_up, snapshot.b1_z)[0]
        else:
            probability_b = None
        calibration_a, context_a = self._calibration_for("A", probability_a)
        calibration_b, context_b = self._calibration_for("B", probability_b)
        decision_a = engine_a.decide(
            snapshot, quotes, fill_probability=fill_probability,
            calibration=calibration_a,
        )
        decision_b = engine_b.decide(
            snapshot, quotes, calibration=calibration_b,
            strike_agreement=agreement,
            active_order=bool(window.broker_for("B", "taker").active_orders),
        )
        self._last_decision_at = now
        self._latest_decisions = {"A": decision_a, "B": decision_b}
        self._latest_calibration = {"A": context_a, "B": context_b}
        history = self._window_calibration_history.setdefault(window.window_id, {})
        for name, decision, probability, context in (
            ("A", decision_a, probability_a, context_a),
            ("B", decision_b, probability_b, context_b),
        ):
            history[name] = {
                "bucket": context["bucket"],
                "probability_up": (
                    decision.probability_up
                    if decision.probability_up is not None else probability),
            }
        for name, decision in self._latest_decisions.items():
            self.store.record_prediction({
                "prediction_id": decision.decision_id,
                "timestamp": now,
                "market_id": quotes.market_id,
                "engine": name,
                "model_version": decision.model_version,
                "feature_snapshot_id": f"{window.window_id}:{format_utc(now)}",
                "probability_json": {"up": decision.probability_up},
                "fair_value_json": {"fair": decision.fair_value},
                "theoretical_edge": decision.theoretical_edge,
                "execution_adjusted_edge": decision.execution_adjusted_edge,
                "decision": decision.action,
                "rejection_reasons_json": list(decision.reasons),
                "config_version": self.config.config_version,
            })
        # Execution is paper-only.  With no live calibration sample both
        # engines normally return NO_TRADE, which is a first-class outcome.
        if decision_a.action == "BUY" and decision_a.token_id is not None \
                and decision_a.executable_price is not None:
            order = window.broker_for("A", "maker").submit_maker(
                market_id=quotes.market_id, token_id=decision_a.token_id,
                side="BUY", limit_price=decision_a.executable_price,
                quantity=quotes.min_order_size, created_at=now,
                best_bid=window.book.best_bid(decision_a.token_id),
                best_ask=window.book.best_ask(decision_a.token_id),
                displayed_size_at_limit=quotes.up.bid_size,
            )
            self.store.record_order(order)
        if decision_b.action == "BUY" and decision_b.token_id is not None:
            token = decision_b.token_id
            levels = window.book.levels(token)
            window.broker_for("B", "taker").execute_taker(
                TakerRequest(
                    market_id=quotes.market_id, token_id=token, side="BUY",
                    shares=quotes.min_order_size, max_top_fraction=0.5,
                ),
                asks=levels["asks"], bids=levels["bids"], at=now,
            )
            self._schedule_new_fills(now)
        self._record_status(now, "A", decision_a)
        self._record_status(now, "B", decision_b)

    # -------------------------------------------------------- markouts/settle
    def _schedule_new_fills(self, now: datetime) -> None:
        window = self._active
        if window is None:
            return
        for engine in ("A", "B"):
            for role in ("maker", "taker"):
                broker = window.broker_for(engine, role)
                for fill in broker.fills:
                    if fill.fill_id in self._recorded_fill_ids:
                        continue
                    scheduler_id = self._markouts.schedule(
                        engine=engine, token_id=fill.token_id,
                        fill_time=fill.timestamp, fill_price=fill.price,
                        side=fill.side, shares=fill.shares,
                    )
                    self._markout_windows[scheduler_id] = window.window_id
                    self._markout_tokens[scheduler_id] = fill.token_id
                    self._markout_engines[scheduler_id] = engine
                    self._recorded_fill_ids.add(fill.fill_id)
                    try:
                        self.store.record_fill(fill, window_id=window.window_id,
                                               role=role)
                    except Exception:
                        pass

    def _observe_markouts(self, now: datetime) -> None:
        emitted = self._markouts.observe(now, self._mids())
        for fill_id, horizon, value in emitted:
            engine = self._markout_engines.get(fill_id)
            if engine is not None:
                self._markout_stats.setdefault(
                    (engine, str(horizon)), []).append(value)
            try:
                self.store.record_markout(fill_id, str(horizon), value, now)
            except Exception:
                pass

    def _settle_window(self, window: PaperLiveWindow, now: datetime) -> None:
        if window.outcome is None:
            return
        if window.state is not WindowState.SETTLED:
            window.state = WindowState.SETTLED
        if window.transition_reason != "gamma_settlement":
            self._persist_window(window, now, "gamma_settlement")
        self._record_live_bucket(window)
        for engine in ("A", "B"):
            for role in ("maker", "taker"):
                broker = window.broker_for(engine, role)
                for order in list(broker.active_orders):
                    broker.cancel(order.order_id, at=now,
                                  reason="window_settlement")
                for token in (window.up_token, window.down_token):
                    if broker.position(token) <= 0.0:
                        continue
                    won = (
                        token == window.up_token and window.outcome == "up"
                    ) or (
                        token == window.down_token and window.outcome == "down"
                    )
                    try:
                        broker.settle(
                            token_id=token, outcome=window.outcome, at=now,
                            payout_per_share=1.0 if won else 0.0,
                        )
                    except ValueError:
                        pass
        try:
            self.store.record_outcome(
                window.window_id, window.outcome,
                window.price_to_beat_tracker.final_price,
                window.price_to_beat, now, "gamma",
            )
        except Exception:
            pass
        for scheduler_id, window_id in list(self._markout_windows.items()):
            if window_id != window.window_id or scheduler_id in self._settled_markouts:
                continue
            token = self._markout_tokens[scheduler_id]
            won = (
                token == window.up_token and window.outcome == "up"
            ) or (
                token == window.down_token and window.outcome == "down"
            )
            try:
                record = self._markouts.settle(
                    scheduler_id, payout=1.0 if won else 0.0, at=now)
            except ValueError:
                continue
            engine = self._markout_engines.get(scheduler_id)
            for horizon, value in record.markouts.items():
                if engine is not None:
                    self._markout_stats.setdefault(
                        (engine, str(horizon)), []).append(value)
                try:
                    self.store.record_markout(
                        scheduler_id, str(horizon), value, now)
                except Exception:
                    pass
            self._settled_markouts.add(scheduler_id)

    # ------------------------------------------------------------ gamma sync
    def _default_gamma_fetch(self, slug: str) -> dict[str, Any] | None:
        import httpx

        with httpx.Client(timeout=10.0, follow_redirects=True) as client:
            response = client.get(
                self.config.endpoints.gamma_events_url,
                params={"slug": slug, "limit": 1},
            )
            response.raise_for_status()
            payload = response.json()
        if isinstance(payload, list):
            return payload[0] if payload and isinstance(payload[0], dict) else None
        return payload if isinstance(payload, dict) else None

    async def _fetch_gamma(self, slug: str) -> dict[str, Any] | None:
        if self._gamma_override is not None:
            result = self._gamma_override(slug)
            if hasattr(result, "__await__"):
                result = await result
            return result
        return await asyncio.to_thread(self._default_gamma_fetch, slug)

    @staticmethod
    def _gamma_outcome(event: Mapping[str, Any]) -> str | None:
        markets = event.get("markets")
        if not isinstance(markets, list) or not markets \
                or not isinstance(markets[0], dict):
            return None
        market = markets[0]
        outcomes = market.get("outcomes")
        prices = market.get("outcomePrices")
        try:
            outcomes = json.loads(outcomes) if isinstance(outcomes, str) else outcomes
            prices = json.loads(prices) if isinstance(prices, str) else prices
        except json.JSONDecodeError:
            return None
        if not isinstance(outcomes, list) or not isinstance(prices, list) \
                or len(outcomes) != len(prices):
            return None
        winners = [
            str(label).strip().lower()
            for label, price in zip(outcomes, prices)
            if str(price) == "1"
        ]
        if len(winners) != 1:
            return None
        winner = winners[0]
        if winner in ("up", "yes"):
            return "up"
        if winner in ("down", "no"):
            return "down"
        return None

    async def _refresh_gamma_metadata(self, now: datetime) -> None:
        windows = list(self._previous)
        if self._active is not None:
            windows.append(self._active)
        interval = max(5.0, self.config.discovery_interval_seconds / 2.0)
        for window in windows:
            if window.state is WindowState.SETTLED:
                continue
            last = self._last_gamma_refresh.get(window.candidate.slug)
            if last is not None and (now - last).total_seconds() < interval:
                continue
            self._last_gamma_refresh[window.candidate.slug] = now
            try:
                event = await self._fetch_gamma(window.candidate.slug)
            except PermissionError:
                raise
            except Exception as exc:
                self._record_gap("gamma", "metadata_error",
                                 f"{type(exc).__name__}: {exc}", now)
                continue
            if not isinstance(event, dict):
                continue
            before_state = window.state
            before_strike = window.price_to_beat
            metadata = event.get("eventMetadata")
            if isinstance(metadata, dict):
                window.on_gamma_metadata(metadata, now)
            derived = self._gamma_outcome(event)
            if derived is not None and window.outcome is None:
                window.on_market_outcome(derived, now)
            if window is self._active and window.price_to_beat is not None \
                    and self._tracker is None:
                self._ensure_tracker(now)
            if window.outcome is not None:
                self._settle_window(window, now)
            if before_state is not WindowState.SETTLED \
                    and window.state is WindowState.SETTLED:
                # _settle_window recorded the gamma_settlement transition.
                pass
            elif window.price_to_beat != before_strike \
                    or isinstance(metadata, dict):
                self._persist_window(window, now, "gamma_metadata_update")

    # --------------------------------------------------------------- status
    def _record_gap(self, source: str, kind: str, detail: str,
                    received: Any) -> None:
        if self.store is None:
            return
        try:
            self.store.record_gap(source, kind, detail, received)
        except PermissionError:
            raise
        except Exception:
            pass

    def _record_status(self, now: datetime, engine: str, decision: Any) -> None:
        try:
            self.store.record_status(StatusEvent(
                self._session_id, now, engine, decision.action,
                {
                    "probability_up": decision.probability_up,
                    "fair_value": decision.fair_value,
                    "execution_adjusted_edge": decision.execution_adjusted_edge,
                    "reasons": list(decision.reasons),
                    "gates": dict(decision.gates),
                    "token_id": decision.token_id,
                    "calibration": dict(self._latest_calibration.get(engine, {})),
                },
            ))
        except Exception:
            pass

    def _markout_average(self, engine: str, horizon: str) -> float | None:
        values = self._markout_stats.get((engine, horizon))
        return sum(values) / len(values) if values else None

    def _status_payload(self, now: datetime,
                        recorder: RecorderStatus) -> dict[str, Any]:
        window = self._active
        engines: dict[str, Any] = {}
        for name in ("A", "B"):
            decision = self._latest_decisions.get(name)
            broker = window.broker_for(name) if window is not None else None
            active_order = broker.active_orders[0] if broker and broker.active_orders else None
            engines[name] = {
                "probability": decision.probability_up if decision else None,
                "fair_value": decision.fair_value if decision else None,
                "execution_adjusted_edge": (
                    decision.execution_adjusted_edge if decision else None),
                "decision": decision.action if decision else "WAITING",
                "reasons": list(decision.reasons) if decision else [],
                "fills": sum(
                    len(window.broker_for(name, role).fills)
                    for role in ("maker", "taker")
                ) if window is not None else 0,
                "pnl": sum(
                    window.broker_for(name, role).cash_usd
                    for role in ("maker", "taker")
                ) if window is not None else 0.0,
                "markout_1s": self._markout_average(name, "1"),
                "markout_5s": self._markout_average(name, "5"),
                "markout_30s": self._markout_average(name, "30"),
                "markout_settlement": self._markout_average(name, "settlement"),
                "active_orders": len(broker.active_orders) if broker else 0,
                "queue_ahead": active_order.queue_ahead if active_order else 0.0,
                "calibration": dict(self._latest_calibration.get(name, {})),
            }
        return {
            "timestamp": format_utc(now),
            "market": window.candidate.slug if window else "discovering",
            "phase": window.state.value if window else "DISCOVERY",
            "seconds_remaining": (
                max((window.candidate.close_timestamp - now).total_seconds(), 0.0)
                if window is not None else None
            ),
            "price_to_beat": window.price_to_beat if window else None,
            "price_to_beat_source": (
                "gamma_eventMetadata.priceToBeat"
                if window is not None and window.price_to_beat is not None
                else "pending_gamma"
            ),
            "data_quality": (
                "ok" if window is not None and window.state is WindowState.ACTIVE
                else "resyncing_or_invalid"
            ),
            "unverified_assumptions": [
                "queue position unobservable",
                "latency is a scenario, not measured",
                "maker rebates excluded",
                "proxy TWAP is model input only and never settles",
                f"recorder pid {recorder.pid} alive={recorder.alive} (read-only)",
            ],
            "calibration": {
                "mode": self.config.calibration_mode,
                "source": (
                    self.calibrator.calibration_source
                    if self.calibrator is not None else None),
                "artifact_sha256": (
                    self.calibrator.artifact_sha256
                    if self.calibrator is not None else None),
                "live_bucket_stats": self._live_bucket_snapshot(),
            },
            "engines": engines,
            "sources": {
                "polymarket": (
                    f"up {window.book.best_bid(window.up_token)}/"
                    f"{window.book.best_ask(window.up_token)} "
                    f"down {window.book.best_bid(window.down_token)}/"
                    f"{window.book.best_ask(window.down_token)}"
                    if window else None
                ),
                "binance": self._spot.latest(now, source="binance"),
                "coinbase": self._spot.latest(now, source="coinbase"),
                "proxy_twap60": self._proxy_twap(now),
            },
            "spread": (
                (window.book.best_ask(window.up_token)
                 - window.book.best_bid(window.up_token))
                if window is not None and window.book.best_ask(window.up_token)
                is not None and window.book.best_bid(window.up_token) is not None
                else None
            ),
            "depth": (
                f"up {window.book.levels(window.up_token)['bids'][0][1]}"
                if window is not None and window.book.levels(window.up_token)["bids"]
                else None
            ),
        }

    def _render(self, now: datetime, recorder: RecorderStatus) -> None:
        if self._last_status_at is not None and (
            now - self._last_status_at
        ).total_seconds() < self.config.status_refresh_seconds:
            return
        self._last_status_at = now
        from .paper_live_status import render_status

        payload = self._status_payload(now, recorder)
        self.output(render_status(payload))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Paper-live public-feed observation (never places orders)")
    parser.add_argument("--config", required=True,
                        help="validated paper-live JSON config")
    parser.add_argument("--base-dir", default=None,
                        help="base directory for relative config paths")
    parser.add_argument("--max-runtime", type=float, default=None,
                        help="optional runtime cap in seconds")
    args = parser.parse_args(argv)
    config = load_paper_live_config(args.config)
    runner = PaperLiveRunner(
        config,
        base_dir=args.base_dir or Path.cwd(),
    )
    result = asyncio.run(runner.run(max_seconds=args.max_runtime))
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
