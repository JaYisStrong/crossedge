"""Source-specific public-feed normalizers.

Every normalizer is pure: it validates a venue payload and returns canonical
normalized events without making network calls, writing data, or substituting
a different source for missing data. Binance bookTicker messages without a
venue timestamp keep ``source_timestamp=None`` (flagged by the ingestor); they
are never stamped with local wall-clock time.
"""

from __future__ import annotations

import json
import math
from typing import Any

from .schema import NormalizedEvent
from .timeutil import (
    TimestampError,
    from_epoch_millis,
    parse_utc,
)


class IgnoredMessage(Exception):
    """A protocol control frame deliberately excluded from canonical events.

    The raw frame is still archived before this exception is raised.
    """


class ValidationError(ValueError):
    """A public-feed payload is structurally or numerically invalid."""


def _number(
    value: Any,
    field: str,
    *,
    positive: bool = False,
    nonnegative: bool = False,
    low: float | None = None,
    high: float | None = None,
) -> float:
    if isinstance(value, bool) or value is None:
        raise ValidationError(f"{field}: expected a number, got {value!r}")
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field}: invalid number {value!r}") from exc
    if not math.isfinite(number):
        raise ValidationError(f"{field}: non-finite number {value!r}")
    if positive and number <= 0:
        raise ValidationError(f"{field}: must be > 0, got {number}")
    if nonnegative and number < 0:
        raise ValidationError(f"{field}: must be >= 0, got {number}")
    if low is not None and number < low:
        raise ValidationError(f"{field}: must be >= {low}, got {number}")
    if high is not None and number > high:
        raise ValidationError(f"{field}: must be <= {high}, got {number}")
    return number


def _optional_millis(value: Any, field: str):
    if value is None or value == "":
        return None
    try:
        return from_epoch_millis(value, field=field)
    except TimestampError as exc:
        raise ValidationError(str(exc)) from exc


def _optional_iso(value: Any, field: str):
    if value is None or value == "":
        return None
    try:
        return parse_utc(value, field=field)
    except TimestampError as exc:
        raise ValidationError(str(exc)) from exc


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text or None


def _binance_parts(payload: Any) -> tuple[dict[str, Any], str, Any]:
    if not isinstance(payload, dict):
        raise ValidationError("binance: payload must be a JSON object")
    original = payload
    if "data" in payload and isinstance(payload["data"], dict) and (
        "stream" in payload or "result" in payload
    ):
        data = payload["data"]
        stream = str(payload.get("stream") or "").lower()
        return data, stream, original
    data = payload
    stream = str(payload.get("stream") or "").lower()
    return data, stream, original


def _normalize_binance(payload: Any) -> list[NormalizedEvent]:
    data, stream, original = _binance_parts(payload)

    is_book_ticker = "bookticker" in stream or (
        all(k in data for k in ("b", "B", "a", "A"))
        and "p" not in data and "q" not in data
    )
    is_trade = (
        "aggtrade" in stream
        or ("trade" in stream and "bookticker" not in stream)
        or ("p" in data and "q" in data)
    )

    if is_book_ticker:
        bid = _number(data.get("b"), "binance.book_ticker.b", positive=True)
        ask = _number(data.get("a"), "binance.book_ticker.a", positive=True)
        _number(data.get("B"), "binance.book_ticker.B", nonnegative=True)
        _number(data.get("A"), "binance.book_ticker.A", nonnegative=True)
        if bid > ask:
            raise ValidationError(
                f"binance book_ticker crossed: bid {bid} > ask {ask}")
        # bookTicker carries no official exchange timestamp; if a venue E/T
        # field is present use it, otherwise leave None for the ingestor flag.
        ts = None
        if data.get("E") is not None:
            ts = _optional_millis(data.get("E"), "binance.book_ticker.E")
        elif data.get("T") is not None:
            ts = _optional_millis(data.get("T"), "binance.book_ticker.T")
        update_id = data.get("u")
        key = None
        if update_id is not None and str(update_id) != "":
            key = f"binance:book_ticker:u:{update_id}"
        return [NormalizedEvent(
            source="binance", channel="book_ticker", payload=original,
            source_timestamp=ts, market_id=None, dedupe_key=key)]

    if is_trade:
        price = _number(data.get("p"), "binance.trade.p", positive=True)
        _number(data.get("q"), "binance.trade.q", positive=True)
        if price <= 0:
            raise ValidationError("binance.trade.p must be > 0")
        ts = _optional_millis(data.get("T"), "binance.trade.T")
        trade_id = data.get("t")
        aggregate_id = data.get("a")
        chosen_id = trade_id if trade_id is not None else aggregate_id
        key = None
        if chosen_id is not None and str(chosen_id) != "":
            key = f"binance:trade:id:{chosen_id}"
        return [NormalizedEvent(
            source="binance", channel="trade", payload=original,
            source_timestamp=ts, market_id=None, dedupe_key=key)]

    raise ValidationError(
        "binance: unsupported payload (expected bookTicker or trade/aggTrade)")


def _normalize_coinbase(payload: Any) -> list[NormalizedEvent]:
    if not isinstance(payload, dict):
        raise ValidationError("coinbase: payload must be a JSON object")
    msg_type = payload.get("type")
    if not isinstance(msg_type, str) or not msg_type:
        raise ValidationError("coinbase: missing message type")
    if msg_type in ("subscriptions", "heartbeat"):
        raise IgnoredMessage(f"coinbase control frame: {msg_type}")
    if msg_type == "error":
        raise ValidationError(
            f"coinbase error frame: {payload.get('message') or payload.get('reason') or 'unknown'}")
    if msg_type != "ticker":
        raise ValidationError(f"coinbase: unsupported message type {msg_type!r}")
    product_id = payload.get("product_id")
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValidationError("coinbase.ticker: missing product_id")
    _number(payload.get("price"), "coinbase.ticker.price", positive=True)
    bid = _number(payload.get("best_bid"), "coinbase.ticker.best_bid", positive=True)
    ask = _number(payload.get("best_ask"), "coinbase.ticker.best_ask", positive=True)
    if bid > ask:
        raise ValidationError(
            f"coinbase ticker crossed: best_bid {bid} > best_ask {ask}")
    if payload.get("best_bid_size") is not None:
        _number(payload.get("best_bid_size"), "coinbase.ticker.best_bid_size",
                nonnegative=True)
    if payload.get("best_ask_size") is not None:
        _number(payload.get("best_ask_size"), "coinbase.ticker.best_ask_size",
                nonnegative=True)
    ts = _optional_iso(payload.get("time"), "coinbase.ticker.time")
    seq = payload.get("sequence")
    if seq is None:
        seq = payload.get("trade_id")
    key = f"coinbase:ticker:sequence:{seq}" if seq is not None and str(seq) != "" else None
    return [NormalizedEvent(
        source="coinbase", channel="ticker", payload=payload,
        source_timestamp=ts, market_id=None, dedupe_key=key)]


def _validate_level(level: Any, field: str) -> None:
    if not isinstance(level, dict):
        raise ValidationError(f"{field}: level must be an object")
    _number(level.get("price"), f"{field}.price", low=0.0, high=1.0)
    _number(level.get("size"), f"{field}.size", nonnegative=True)


def _validate_snapshot(snapshot: Any) -> NormalizedEvent:
    if not isinstance(snapshot, dict):
        raise ValidationError("polymarket.book_snapshot: snapshot must be an object")
    asset_id = snapshot.get("asset_id")
    if not isinstance(asset_id, str) or not asset_id.strip():
        raise ValidationError("polymarket.book_snapshot: missing asset_id")
    bids = snapshot.get("bids")
    asks = snapshot.get("asks")
    if not isinstance(bids, list) or not isinstance(asks, list):
        raise ValidationError("polymarket.book_snapshot: bids and asks must be lists")
    for i, level in enumerate(bids):
        _validate_level(level, f"polymarket.book_snapshot.bids[{i}]")
    for i, level in enumerate(asks):
        _validate_level(level, f"polymarket.book_snapshot.asks[{i}]")
    if bids and asks:
        best_bid = max(float(x["price"]) for x in bids)
        best_ask = min(float(x["price"]) for x in asks)
        if best_bid > best_ask:
            raise ValidationError(
                f"polymarket book_snapshot crossed: {best_bid} > {best_ask}")
    ts = _optional_millis(snapshot.get("timestamp"),
                          "polymarket.book_snapshot.timestamp")
    snap_hash = _optional_str(snapshot.get("hash"))
    key = f"snapshot:{snap_hash}" if snap_hash else None
    return NormalizedEvent(
        source="polymarket", channel="book_snapshot", payload=snapshot,
        source_timestamp=ts, market_id=_optional_str(snapshot.get("market")),
        dedupe_key=key)


def _normalize_polymarket(payload: Any) -> list[NormalizedEvent]:
    if isinstance(payload, list):
        if not payload:
            raise ValidationError("polymarket: empty snapshot list")
        return [_validate_snapshot(snapshot) for snapshot in payload]
    if not isinstance(payload, dict):
        raise ValidationError("polymarket: payload must be an object or snapshot list")

    event_type = payload.get("event_type")
    event_type_l = event_type.lower() if isinstance(event_type, str) else ""

    if "price_changes" in payload or event_type_l in ("price_change", "price_changes"):
        changes = payload.get("price_changes")
        if not isinstance(changes, list) or not changes:
            raise ValidationError("polymarket.price_changes: empty or missing price_changes")
        for i, change in enumerate(changes):
            if not isinstance(change, dict):
                raise ValidationError(f"polymarket.price_changes[{i}]: must be an object")
            asset_id = change.get("asset_id")
            if not isinstance(asset_id, str) or not asset_id.strip():
                raise ValidationError(f"polymarket.price_changes[{i}]: missing asset_id")
            _number(change.get("price"), f"polymarket.price_changes[{i}].price",
                    low=0.0, high=1.0)
            _number(change.get("size"), f"polymarket.price_changes[{i}].size",
                    nonnegative=True)
            side = change.get("side")
            if side not in ("BUY", "SELL"):
                raise ValidationError(
                    f"polymarket.price_changes[{i}]: side must be BUY or SELL, got {side!r}")
        ts = _optional_millis(payload.get("timestamp"),
                              "polymarket.price_changes.timestamp")
        return [NormalizedEvent(
            source="polymarket", channel="price_changes", payload=payload,
            source_timestamp=ts, market_id=_optional_str(payload.get("market")))]

    if event_type_l == "tick_size_change":
        asset_id = payload.get("asset_id")
        if asset_id is not None and (not isinstance(asset_id, str) or not asset_id.strip()):
            raise ValidationError("polymarket.tick_size_change: invalid asset_id")
        _number(payload.get("old_tick_size"), "polymarket.tick_size_change.old_tick_size",
                positive=True)
        _number(payload.get("new_tick_size"), "polymarket.tick_size_change.new_tick_size",
                positive=True)
        ts = _optional_millis(payload.get("timestamp"),
                              "polymarket.tick_size_change.timestamp")
        return [NormalizedEvent(
            source="polymarket", channel="tick_size_change", payload=payload,
            source_timestamp=ts, market_id=_optional_str(payload.get("market")))]

    if event_type_l in ("last_trade_price", "trade") or (
        "price" in payload and "asset_id" in payload
    ):
        asset_id = payload.get("asset_id")
        if not isinstance(asset_id, str) or not asset_id.strip():
            raise ValidationError("polymarket.trade: missing asset_id")
        _number(payload.get("price"), "polymarket.trade.price",
                low=0.0, high=1.0)
        _number(payload.get("size"), "polymarket.trade.size", nonnegative=True)
        side = payload.get("side")
        if side is not None and side not in ("BUY", "SELL"):
            raise ValidationError(
                f"polymarket.trade: side must be BUY or SELL when present, got {side!r}")
        ts = _optional_millis(payload.get("timestamp"), "polymarket.trade.timestamp")
        tx_hash = _optional_str(payload.get("transaction_hash"))
        key = f"trade:{tx_hash}" if tx_hash else None
        return [NormalizedEvent(
            source="polymarket", channel="trade", payload=payload,
            source_timestamp=ts, market_id=_optional_str(payload.get("market")),
            dedupe_key=key)]

    if "bids" in payload or "asks" in payload:
        return [_validate_snapshot(payload)]

    raise ValidationError(
        f"polymarket: unsupported event_type {event_type!r} or payload shape")


_CHAINLINK_CHANNELS = {
    "crypto_prices_chainlink": "chainlink_btc_usd",
    "crypto_prices_twap_sixty": "chainlink_twap60",
    "crypto_prices_twap_thirty": "chainlink_twap30",
}


def _chainlink_inner(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ValidationError("chainlink: frame must be an object")
    if "topic" in payload and "payload" in payload:
        return payload
    raw = payload.get("raw")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            inner = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"chainlink: malformed raw JSON: {exc}") from exc
        if not isinstance(inner, dict):
            raise ValidationError("chainlink: raw JSON must be an object")
        return inner
    raise ValidationError("chainlink: frame has no structured raw payload")


def _normalize_chainlink(payload: Any) -> list[NormalizedEvent]:
    inner = _chainlink_inner(payload)
    topic = inner.get("topic")
    channel = _CHAINLINK_CHANNELS.get(topic) if isinstance(topic, str) else None
    if channel is None:
        raise ValidationError(f"chainlink: unsupported topic {topic!r}")
    body = inner.get("payload")
    if not isinstance(body, dict):
        raise ValidationError("chainlink: missing payload object")
    if "value" not in body:
        raise ValidationError("chainlink: missing value")
    _number(body.get("value"), "chainlink.payload.value", positive=True)
    if body.get("symbol") is not None:
        symbol = body.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValidationError("chainlink: invalid symbol")
    ts = _optional_millis(body.get("timestamp"), "chainlink.payload.timestamp")
    return [NormalizedEvent(
        source="chainlink", channel=channel, payload=inner,
        source_timestamp=ts, market_id=None)]


def detect_channel(source: str, payload: Any) -> str:
    """Best-effort, non-throwing raw channel label for archive partitioning."""
    try:
        if source == "binance":
            data, stream, _ = _binance_parts(payload)
            if "bookticker" in stream:
                return "book_ticker"
            if "aggtrade" in stream or "trade" in stream:
                return "trade"
            if all(k in data for k in ("b", "B", "a", "A")) and "p" not in data:
                return "book_ticker"
            if "p" in data and "q" in data:
                return "trade"
            return "unknown"
        if source == "coinbase":
            if isinstance(payload, dict) and isinstance(payload.get("type"), str):
                return payload["type"]
            return "unknown"
        if source == "polymarket":
            if isinstance(payload, list):
                return "polymarket_book_snapshot"
            if isinstance(payload, dict):
                et = payload.get("event_type")
                et_l = et.lower() if isinstance(et, str) else ""
                if "price_changes" in payload or et_l in ("price_change", "price_changes"):
                    return "polymarket_price_changes"
                if et_l == "tick_size_change":
                    return "polymarket_tick_size_change"
                if et_l in ("last_trade_price", "trade") or (
                    "price" in payload and "asset_id" in payload
                ):
                    return "polymarket_trade"
                if "bids" in payload or "asks" in payload or et_l == "book":
                    return "polymarket_book_snapshot"
            return "polymarket_unknown"
        if source == "chainlink":
            try:
                inner = _chainlink_inner(payload)
                topic = inner.get("topic")
                channel = _CHAINLINK_CHANNELS.get(topic, "unknown")
                return f"chainlink_{channel}"
            except ValidationError:
                return "chainlink_unknown"
    except (ValidationError, KeyError, TypeError):
        return "unknown"
    return "unknown"


def normalize_message(source: str, payload: Any) -> list[NormalizedEvent]:
    """Validate and normalize one parsed public-feed message.

    Raises ``ValidationError`` for malformed/unsupported data and
    ``IgnoredMessage`` for transport control frames. No fallback source is
    ever substituted.
    """
    if source == "binance":
        return _normalize_binance(payload)
    if source == "coinbase":
        return _normalize_coinbase(payload)
    if source == "polymarket":
        return _normalize_polymarket(payload)
    if source == "chainlink":
        return _normalize_chainlink(payload)
    raise ValidationError(f"unsupported source {source!r}")
