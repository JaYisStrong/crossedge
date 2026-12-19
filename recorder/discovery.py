"""Discover active BTC 5-minute Up/Down markets and verify SPEC section 3 fields.

All data comes from public Gamma/CLOB REST endpoints. Nothing here places or
simulates an order. A market is marked ``simulation_eligible`` only when every
section 3 field is verified from that market's own rules/API record.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import httpx

GAMMA_EVENTS = "https://gamma-api.polymarket.com/events"
SLUG_PREFIX = "btc-updown-5m-"


@dataclass
class MarketSpec:
    slug: str
    condition_id: str
    yes_token_id: str
    no_token_id: str
    settlement_source: str
    settlement_rule_text: str
    settlement_timestamp: str
    equality_is_up: bool
    start_reference_rule: str
    fees_enabled: bool | None
    fee_rate: float | None
    fee_exponent: float | None
    fee_taker_only: bool | None
    fee_rebate_rate: float | None
    tick_size: float | None
    min_order_size: float | None
    verification: dict[str, bool] = field(default_factory=dict)
    exclude_reasons: list[str] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def simulation_eligible(self) -> bool:
        return not self.exclude_reasons and all(self.verification.values())

    def as_dict(self) -> dict[str, Any]:
        d = self.__dict__.copy()
        d["simulation_eligible"] = self.simulation_eligible
        return d


def slug_for_window(epoch_seconds: int) -> str:
    """Slug is keyed to the 5-minute window containing ``epoch_seconds``."""
    return f"{SLUG_PREFIX}{epoch_seconds // 300 * 300}"


def candidate_slugs(now_epoch: int, lookback: int = 1, lookahead: int = 6) -> list[str]:
    base = now_epoch // 300 * 300
    return [slug_for_window(base + k * 300)
            for k in range(-lookback, lookahead + 1)]


def _parse_json_field(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return None
    return value


def parse_market(event: dict[str, Any]) -> MarketSpec:
    """Build a MarketSpec from one Gamma event, flagging unverifiable fields."""
    markets = event.get("markets") or []
    if len(markets) != 1:
        raise ValueError(f"expected exactly one market in event, got {len(markets)}")
    m = markets[0]

    tokens = _parse_json_field(m.get("clobTokenIds")) or []
    outcomes = [str(o).lower() for o in (_parse_json_field(m.get("outcomes")) or [])]
    yes_token = no_token = ""
    if len(tokens) == 2 and len(outcomes) == 2:
        for token, outcome in zip(tokens, outcomes):
            if outcome in ("up", "yes"):
                yes_token = str(token)
            elif outcome in ("down", "no"):
                no_token = str(token)

    description = str(m.get("description") or event.get("description") or "")
    resolution_source = str(m.get("resolutionSource") or event.get("resolutionSource") or "")
    rule_text = " ".join(description.split())
    equality_is_up = "greater than or equal" in rule_text.lower()
    config = m.get("cryptoMarketConfig") or {}
    twap_confirmed = (
        bool(config.get("twapEnabled"))
        and int(config.get("twapLookbackSeconds") or 0) == 60
        and "60s" in resolution_source.lower()
    )

    fee = m.get("feeSchedule") or {}
    verification = {
        "market_id": bool(m.get("conditionId")),
        "token_ids": bool(yes_token and no_token),
        "settlement_reference": twap_confirmed and "chain.link" in resolution_source.lower(),
        "start_reference_price": False,
        "settlement_timestamp": bool(m.get("endDate")) and equality_is_up,
        "fee_rule": bool(m.get("feesEnabled")) and bool(fee) and "rate" in fee,
        "min_order_size": m.get("orderMinSize") is not None,
        "tick_size": m.get("orderPriceMinTickSize") is not None,
    }
    reasons = []
    if not verification["start_reference_price"]:
        reasons.append(
            "start_reference_price: rules name the price at the beginning of the "
            "range but do not state whether it is a spot print or a 60s TWAP value")

    for key, ok in verification.items():
        if not ok and key != "start_reference_price":
            reasons.append(f"{key}: missing or ambiguous in public market record")

    return MarketSpec(
        slug=str(m.get("slug") or event.get("slug") or ""),
        condition_id=str(m.get("conditionId") or ""),
        yes_token_id=yes_token,
        no_token_id=no_token,
        settlement_source=resolution_source,
        settlement_rule_text=rule_text,
        settlement_timestamp=str(m.get("endDate") or event.get("endDate") or ""),
        equality_is_up=equality_is_up,
        start_reference_rule=(
            "price at the beginning of the range (capture method not specified)"
            if rule_text else ""),
        fees_enabled=m.get("feesEnabled"),
        fee_rate=fee.get("rate"),
        fee_exponent=fee.get("exponent"),
        fee_taker_only=fee.get("takerOnly"),
        fee_rebate_rate=fee.get("rebateRate"),
        tick_size=m.get("orderPriceMinTickSize"),
        min_order_size=m.get("orderMinSize"),
        verification=verification,
        exclude_reasons=reasons,
        raw={"event": event, "market": m},
    )


def discover_active_markets(client: httpx.Client, now_epoch: int,
                            lookback: int = 1, lookahead: int = 6) -> list[MarketSpec]:
    """Fetch candidate 5-minute markets and return the active, open ones."""
    specs: list[MarketSpec] = []
    now = datetime.fromtimestamp(now_epoch, tz=timezone.utc)
    for slug in candidate_slugs(now_epoch, lookback, lookahead):
        try:
            response = client.get(GAMMA_EVENTS, params={"limit": 1, "slug": slug}, timeout=10.0)
            if response.status_code != 200:
                continue
            events = response.json()
        except Exception:
            continue
        if not events:
            continue
        event = events[0]
        m = (event.get("markets") or [{}])[0]
        if m.get("active") and not m.get("closed") and is_open_at(m, now):
            specs.append(parse_market(event))
    return specs


def utc_now_epoch() -> int:
    return int(datetime.now(timezone.utc).timestamp())


def parse_utc(value: Any) -> datetime | None:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


def is_open_at(market: dict[str, Any], now: datetime) -> bool:
    """An active flag alone is not enough; the settlement time must be ahead."""
    end = parse_utc(market.get("endDate") or market.get("end_date_iso"))
    start = parse_utc(market.get("startDate"))
    return bool(end and end > now and (start is None or start <= now))
