"""Gamma market discovery and Phase 1 metadata parsing.

Source hierarchy (D1): Gamma ``feeSchedule`` and ``endDate`` are authoritative;
CLOB legacy base-fee fields (``1000``) and ``end_date_iso`` are retained in raw
payloads but never used for fees or close-time calculations. Each window is
validated against its slug epoch (``slug_epoch + 300s``). Per-market tick and
minimum order sizes are parsed from the fetched Gamma market and never
hardcoded.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from .timeutil import TimestampError, format_utc, parse_utc

WINDOW_SECONDS = 300
SLUG_PREFIX = "btc-updown-5m-"
_SLUG_RE = re.compile(r"^btc-updown-5m-(\d+)$")


class GammaParseError(ValueError):
    """A Gamma event could not be parsed as an event/market object."""


@dataclass(frozen=True)
class MarketCandidate:
    slug: str
    condition_id: str | None
    question: str | None
    slug_epoch: int | None
    window_start: datetime | None
    close_timestamp: datetime | None
    expected_close_timestamp: datetime | None
    up_token_id: str | None
    down_token_id: str | None
    outcomes: tuple[str, ...]
    outcome_token_ids: tuple[str, ...]
    settlement_source: str | None
    rule_text: str | None
    fees_enabled: bool | None
    fee_rate: float | None
    fee_exponent: float | None
    fee_taker_only: bool | None
    fee_rebate_rate: float | None
    tick_size: float | None
    min_order_size: float | None
    active: bool
    closed: bool
    accepting_orders: bool
    inference: str
    raw_event: dict[str, Any]
    raw_market: dict[str, Any]
    verification: dict[str, bool]
    exclude_reasons: tuple[str, ...]

    @property
    def is_verified(self) -> bool:
        """True only when every Phase 1 structural check passed."""
        return not self.exclude_reasons

    @property
    def metadata_verified(self) -> bool:
        return self.is_verified

    @property
    def token_ids(self) -> tuple[str, ...]:
        """CLOB token IDs ordered as up/down when mapping is verified."""
        if self.up_token_id and self.down_token_id:
            return (self.up_token_id, self.down_token_id)
        return self.outcome_token_ids

    def is_subscribable(self, now: Any) -> bool:
        """Whether this market is currently open for public book subscription."""
        when = parse_utc(now, field="now")
        if not self.is_verified:
            return False
        if not (self.active and self.accepting_orders and not self.closed):
            return False
        if self.close_timestamp is None:
            return False
        return self.close_timestamp > when


def _parse_list_field(value: Any, field: str, reasons: list[str]) -> list[Any] | None:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            reasons.append(f"{field}_invalid_json")
            return None
        if not isinstance(parsed, list):
            reasons.append(f"{field}_invalid")
            return None
        return parsed
    if value is None:
        reasons.append(f"{field}_missing")
        return None
    reasons.append(f"{field}_invalid")
    return None


def _finite_positive(value: Any, *, low: float | None = None,
                     high: float | None = None) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    if not math.isfinite(number):
        return None
    if low is not None and number < low:
        return None
    if high is not None and number > high:
        return None
    return number


def parse_gamma_market(event: dict[str, Any], market: dict[str, Any],
                       now: Any = None) -> MarketCandidate:
    if not isinstance(event, dict):
        raise GammaParseError("Gamma event must be a JSON object")
    if not isinstance(market, dict):
        raise GammaParseError("Gamma market must be a JSON object")
    if now is not None:
        parse_utc(now, field="now")
    reasons: list[str] = []
    verification: dict[str, bool] = {}

    event_slug = event.get("slug")
    market_slug = market.get("slug")
    if isinstance(event_slug, str) and isinstance(market_slug, str) \
            and event_slug and market_slug and event_slug != market_slug:
        reasons.append("slug_mismatch")
    raw_slug = market_slug if isinstance(market_slug, str) and market_slug else event_slug
    slug = raw_slug.strip() if isinstance(raw_slug, str) else ""
    epoch: int | None = None
    window_start: datetime | None = None
    expected_close: datetime | None = None
    match = _SLUG_RE.fullmatch(slug)
    if not match:
        reasons.append("slug_invalid")
        verification["slug"] = False
    else:
        epoch = int(match.group(1))
        if epoch <= 0:
            reasons.append("slug_invalid")
            verification["slug"] = False
            epoch = None
        else:
            window_start = datetime.fromtimestamp(epoch, tz=timezone.utc)
            expected_close = window_start + timedelta(seconds=WINDOW_SECONDS)
            verification["slug"] = True

    condition_id = market.get("conditionId")
    if not isinstance(condition_id, str) or not condition_id.strip():
        condition_id = None
        reasons.append("condition_id_missing")
        verification["condition_id"] = False
    else:
        condition_id = condition_id.strip()
        verification["condition_id"] = True

    question = market.get("question")
    if not isinstance(question, str) or not question.strip():
        question = None

    outcomes_raw = _parse_list_field(market.get("outcomes"), "outcomes", reasons)
    tokens_raw = _parse_list_field(
        market.get("clobTokenIds"), "clob_token_ids", reasons)
    outcomes: tuple[str, ...] = ()
    outcome_token_ids: tuple[str, ...] = ()
    outcomes_ok = False
    tokens_ok = False
    if isinstance(outcomes_raw, list):
        if all(isinstance(x, str) and x.strip() for x in outcomes_raw):
            outcomes = tuple(x.strip() for x in outcomes_raw)
            outcomes_ok = True
        else:
            reasons.append("outcomes_invalid")
    if isinstance(tokens_raw, list):
        if all(isinstance(x, str) and x.strip() for x in tokens_raw):
            outcome_token_ids = tuple(x.strip() for x in tokens_raw)
            tokens_ok = True
        else:
            reasons.append("clob_token_ids_invalid")

    up_token: str | None = None
    down_token: str | None = None
    labels_lower = [x.lower() for x in outcomes]
    if outcomes_ok and tokens_ok and len(outcomes) == 2 \
            and len(outcome_token_ids) == 2:
        up_idx = [i for i, label in enumerate(labels_lower) if label in ("up", "yes")]
        down_idx = [i for i, label in enumerate(labels_lower)
                    if label in ("down", "no")]
        if len(up_idx) == 1 and len(down_idx) == 1 and up_idx[0] != down_idx[0]:
            up_token = outcome_token_ids[up_idx[0]]
            down_token = outcome_token_ids[down_idx[0]]
            if up_token == down_token:
                up_token = down_token = None
                reasons.append("token_mapping_unverified")
                verification["token_mapping"] = False
            else:
                verification["token_mapping"] = True
        else:
            reasons.append("token_mapping_unverified")
            verification["token_mapping"] = False
    else:
        if outcomes_ok or tokens_ok:
            reasons.append("token_mapping_unverified")
        verification["token_mapping"] = False

    fees_enabled_raw = market.get("feesEnabled")
    fees_enabled = fees_enabled_raw if isinstance(fees_enabled_raw, bool) else None
    if fees_enabled is True:
        verification["fees_enabled"] = True
    else:
        reasons.append("fees_enabled_not_true")
        verification["fees_enabled"] = False

    fee_rate: float | None = None
    fee_exponent: float | None = None
    fee_taker_only: bool | None = None
    fee_rebate_rate: float | None = None
    fee_schedule = market.get("feeSchedule")
    if not isinstance(fee_schedule, dict):
        reasons.append("fee_schedule_missing")
        verification["fee_schedule"] = False
    else:
        rate = _finite_positive(fee_schedule.get("rate"), low=0.0, high=1.0)
        exponent = _finite_positive(fee_schedule.get("exponent"), low=0.0)
        taker_only = fee_schedule.get("takerOnly")
        rebate = fee_schedule.get("rebateRate")
        rebate_ok = True
        if rebate is not None:
            rebate_value = _finite_positive(rebate, low=0.0)
            if rebate_value is None:
                rebate_ok = False
            else:
                fee_rebate_rate = rebate_value
        if rate is None or exponent is None or not isinstance(taker_only, bool) \
                or not rebate_ok:
            reasons.append("fee_schedule_invalid")
            verification["fee_schedule"] = False
            fee_rate = fee_exponent = fee_rebate_rate = None
            fee_taker_only = None
        else:
            fee_rate = rate
            fee_exponent = exponent
            fee_taker_only = taker_only
            verification["fee_schedule"] = True

    tick_size = _finite_positive(
        market.get("orderPriceMinTickSize"), low=0.0, high=1.0)
    if tick_size is None or tick_size <= 0:
        tick_size = None
        reasons.append("tick_size_unavailable")
        verification["tick_size"] = False
    else:
        verification["tick_size"] = True

    min_order_size = _finite_positive(market.get("orderMinSize"), low=0.0)
    if min_order_size is None or min_order_size <= 0:
        min_order_size = None
        reasons.append("min_order_size_unavailable")
        verification["min_order_size"] = False
    else:
        verification["min_order_size"] = True

    rule_text_raw = market.get("description")
    rule_text = rule_text_raw.strip() if isinstance(rule_text_raw, str) \
        and rule_text_raw.strip() else None
    if rule_text is None:
        reasons.append("rule_text_missing")
        verification["rule_text"] = False
    else:
        verification["rule_text"] = True
    resolution_raw = market.get("resolutionSource")
    settlement_source = resolution_raw.strip() if isinstance(resolution_raw, str) \
        and resolution_raw.strip() else None
    if settlement_source is None:
        reasons.append("resolution_source_missing")
        verification["resolution_source"] = False
    else:
        verification["resolution_source"] = True

    close_raw = market.get("endDate")
    if not isinstance(close_raw, str) or not close_raw.strip():
        close_raw = event.get("endDate")
    close_timestamp: datetime | None = None
    close_ok = False
    if not isinstance(close_raw, str) or not close_raw.strip():
        reasons.append("close_timestamp_missing")
    else:
        try:
            close_timestamp = parse_utc(close_raw.strip(), field="endDate")
        except TimestampError:
            reasons.append("close_timestamp_invalid")
            close_timestamp = None
        else:
            event_close_raw = event.get("endDate")
            if isinstance(event_close_raw, str) and event_close_raw.strip():
                try:
                    event_close = parse_utc(event_close_raw.strip(), field="endDate")
                except TimestampError:
                    reasons.append("event_close_timestamp_invalid")
                else:
                    if event_close != close_timestamp:
                        reasons.append("close_timestamp_source_disagreement")
            if expected_close is None:
                pass
            elif close_timestamp != expected_close:
                reasons.append("close_timestamp_mismatch")
            else:
                close_ok = True
    verification["close_timestamp"] = close_ok
    if expected_close is not None and close_timestamp is None:
        verification.setdefault("close_timestamp", False)

    active = market.get("active") is True
    closed = market.get("closed") is True
    accepting_orders = market.get("acceptingOrders") is True

    return MarketCandidate(
        slug=slug,
        condition_id=condition_id,
        question=question,
        slug_epoch=epoch,
        window_start=window_start,
        close_timestamp=close_timestamp,
        expected_close_timestamp=expected_close,
        up_token_id=up_token,
        down_token_id=down_token,
        outcomes=outcomes,
        outcome_token_ids=outcome_token_ids,
        settlement_source=settlement_source,
        rule_text=rule_text,
        fees_enabled=fees_enabled,
        fee_rate=fee_rate,
        fee_exponent=fee_exponent,
        fee_taker_only=fee_taker_only,
        fee_rebate_rate=fee_rebate_rate,
        tick_size=tick_size,
        min_order_size=min_order_size,
        active=active,
        closed=closed,
        accepting_orders=accepting_orders,
        inference="phase1_gamma_only",
        raw_event=event,
        raw_market=market,
        verification=verification,
        exclude_reasons=tuple(dict.fromkeys(reasons)),
    )


def parse_gamma_event(event: dict[str, Any], now: Any = None) -> list[MarketCandidate]:
    if not isinstance(event, dict):
        raise GammaParseError("Gamma event must be a JSON object")
    if now is not None:
        parse_utc(now, field="now")
    markets = event.get("markets")
    if not isinstance(markets, list):
        return []
    candidates: list[MarketCandidate] = []
    for market in markets:
        if not isinstance(market, dict):
            continue
        candidates.append(parse_gamma_market(event, market, now))
    return candidates


def discover_active_markets(
    client: Any,
    events_url: str,
    *,
    now: Any,
    lookback: int = 1,
    lookahead: int = 2,
) -> list[MarketCandidate]:
    """Query Gamma for BTC 5-minute windows near ``now`` and return usable ones."""
    when = parse_utc(now, field="now")
    if not isinstance(events_url, str) or not events_url.startswith(("http://", "https://")):
        raise GammaParseError("events_url must be an HTTP(S) URL")
    if isinstance(lookback, bool) or not isinstance(lookback, int) or lookback < 0:
        raise GammaParseError("lookback must be a non-negative integer")
    if isinstance(lookahead, bool) or not isinstance(lookahead, int) or lookahead < 0:
        raise GammaParseError("lookahead must be a non-negative integer")
    base_epoch = int(math.floor(when.timestamp() / WINDOW_SECONDS) * WINDOW_SECONDS)
    found: list[MarketCandidate] = []
    seen: set[str] = set()
    for offset in range(-lookback, lookahead + 1):
        slug = f"{SLUG_PREFIX}{base_epoch + offset * WINDOW_SECONDS}"
        response = client.get(events_url, params={"slug": slug, "limit": 1})
        response.raise_for_status()
        payload = response.json()
        if payload is None:
            continue
        if not isinstance(payload, list):
            raise GammaParseError(f"Gamma response for {slug} was not a list")
        for event in payload:
            if not isinstance(event, dict):
                continue
            for candidate in parse_gamma_event(event, when):
                if candidate.slug != slug:
                    continue
                if not candidate.is_subscribable(when):
                    continue
                if candidate.condition_id in seen:
                    continue
                seen.add(candidate.condition_id or "")
                found.append(candidate)
    found.sort(key=lambda c: (
        c.close_timestamp or datetime.max.replace(tzinfo=timezone.utc), c.slug))
    return found


def market_record(candidate: MarketCandidate, seen_at: Any) -> dict[str, Any]:
    """Build a SQLite markets upsert record from a parsed Gamma candidate."""
    seen = parse_utc(seen_at, field="seen_at")
    rule_text = candidate.rule_text
    rule_sha = hashlib.sha256(rule_text.encode("utf-8")).hexdigest() \
        if rule_text is not None else None
    lower_rule = (rule_text or "").lower()
    status = "phase1_verified" if candidate.is_verified else (
        "phase1_excluded:" + ",".join(candidate.exclude_reasons))
    raw_json = json.dumps(candidate.raw_market, ensure_ascii=False,
                          separators=(",", ":"), allow_nan=False)
    return {
        "condition_id": candidate.condition_id,
        "slug": candidate.slug,
        "yes_token_id": candidate.up_token_id,
        "no_token_id": candidate.down_token_id,
        "start_timestamp": format_utc(candidate.window_start)
            if candidate.window_start is not None else None,
        "settlement_deadline": format_utc(candidate.close_timestamp)
            if candidate.close_timestamp is not None else None,
        "settlement_source": candidate.settlement_source,
        "rule_text": rule_text,
        "rule_text_sha256": rule_sha,
        "settlement_model": None,
        "twap_lookback_seconds": None,
        "equality_resolves_up": int(
            "greater than or equal" in lower_rule),
        "provisional_start_ref": 0,
        "rule_verified": 0,
        "token_mapping_verified": int(bool(
            candidate.verification.get("token_mapping"))),
        "fees_enabled": int(candidate.fees_enabled)
            if candidate.fees_enabled is not None else None,
        "fee_taker_rate": candidate.fee_rate,
        "fee_maker_rate": None,
        "fee_exponent": candidate.fee_exponent,
        "fee_taker_only": int(candidate.fee_taker_only)
            if candidate.fee_taker_only is not None else None,
        "tick_size": candidate.tick_size,
        "min_order_size": candidate.min_order_size,
        "metadata_status": status,
        "raw_json": raw_json,
        "first_seen_timestamp": format_utc(seen),
        "last_updated_timestamp": format_utc(seen),
    }


__all__ = [
    "GammaParseError",
    "MarketCandidate",
    "SLUG_PREFIX",
    "WINDOW_SECONDS",
    "discover_active_markets",
    "market_record",
    "parse_gamma_event",
    "parse_gamma_market",
]
