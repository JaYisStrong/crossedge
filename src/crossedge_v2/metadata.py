"""Per-market metadata, fee/tick/minimum service and D1/D4 rule classification.

Gamma is authoritative for feeSchedule and exact close timestamps; CLOB
legacy base-fee fields and ``end_date_iso`` are preserved in raw payloads,
logged as disagreements, and never used in calculations.  Token mapping is
validated explicitly by outcome label rather than by array index.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from .timeutil import format_utc, parse_utc

__all__ = [
    "MetadataError", "TokenMapping", "validate_token_mapping",
    "FeeSchedule", "parse_fee_schedule", "RuleClassification",
    "classify_settlement_rule", "MetadataConfig", "load_metadata_config",
    "MarketMetadata", "parse_market_metadata", "MarketMetadataService",
    "round_to_tick",
]

DEFAULT_GAMMA_EVENTS_URL = "https://gamma-api.polymarket.com/events"
DEFAULT_TWAP60_STREAM_URL = "https://data.chain.link/streams/btc-usd-twap-60s-streams"
_SLUG_RE = re.compile(r"^btc-updown-5m-(\d+)$")
_METADATA_CONFIG_KEYS = frozenset({
    "schema_version", "config_version", "gamma_events_url",
    "chainlink_twap60_stream_url", "fee_round_decimals", "reference_asset",
})


class MetadataError(ValueError):
    """Malformed or unusable per-market metadata / public fetch payload."""


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


def _json_sequence(value: Any, field: str, reasons: list[str]) -> list[Any] | None:
    if isinstance(value, (list, tuple)):
        return list(value)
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
    reasons.append(f"{field}_invalid")
    return None


@dataclass(frozen=True)
class TokenMapping:
    condition_id: str | None
    up_token_id: str | None
    down_token_id: str | None
    outcomes: tuple[str, ...]
    token_ids: tuple[str, ...]
    verified: bool
    reasons: tuple[str, ...]


def validate_token_mapping(
    outcomes: Any, token_ids: Any, *, condition_id: str | None = None,
) -> TokenMapping:
    reasons: list[str] = []
    parsed_outcomes = _json_sequence(outcomes, "outcomes", reasons)
    parsed_tokens = _json_sequence(token_ids, "token_ids", reasons)
    outcome_tuple: tuple[str, ...] = ()
    token_tuple: tuple[str, ...] = ()
    if parsed_outcomes is not None:
        if len(parsed_outcomes) != 2:
            reasons.append("outcomes_length_invalid")
        if all(isinstance(x, str) and x.strip() for x in parsed_outcomes):
            outcome_tuple = tuple(x.strip() for x in parsed_outcomes)
        else:
            reasons.append("outcome_labels_invalid")
    if parsed_tokens is not None:
        if len(parsed_tokens) != 2:
            reasons.append("token_ids_length_invalid")
        if all(isinstance(x, str) and x.strip() for x in parsed_tokens):
            token_tuple = tuple(x.strip() for x in parsed_tokens)
        else:
            reasons.append("token_id_invalid")
    up_idx: list[int] = []
    down_idx: list[int] = []
    if len(outcome_tuple) == 2:
        labels = [x.lower() for x in outcome_tuple]
        up_idx = [i for i, x in enumerate(labels) if x in ("up", "yes")]
        down_idx = [i for i, x in enumerate(labels) if x in ("down", "no")]
        if len(up_idx) != 1 or len(down_idx) != 1 or up_idx[0] == down_idx[0]:
            reasons.append("outcome_labels_invalid")
    if len(token_tuple) == 2 and token_tuple[0] == token_tuple[1]:
        reasons.append("duplicate_token_id")
    unique_reasons = tuple(dict.fromkeys(reasons))
    if unique_reasons or len(outcome_tuple) != 2 or len(token_tuple) != 2:
        return TokenMapping(condition_id, None, None, outcome_tuple,
                            token_tuple, False, unique_reasons)
    up_token = token_tuple[up_idx[0]]
    down_token = token_tuple[down_idx[0]]
    return TokenMapping(condition_id, up_token, down_token, outcome_tuple,
                        token_tuple, True, ())


@dataclass(frozen=True)
class FeeSchedule:
    fees_enabled: bool | None
    rate: float | None
    exponent: float | None
    taker_only: bool | None
    rebate_rate: float | None
    verified: bool
    reasons: tuple[str, ...]
    source: str = "gamma_feeSchedule"
    round_decimals: int = 5

    def fee_for_shares(
        self, shares: float, price: float, *, role: str = "taker",
    ) -> float:
        if not self.verified or self.rate is None or self.exponent is None \
                or self.taker_only is None:
            raise MetadataError("fee schedule is unverified")
        shares_v = _finite(shares, "shares")
        price_v = _finite(price, "price")
        if shares_v <= 0.0:
            raise ValueError("shares must be positive")
        if price_v < 0.0 or price_v > 1.0:
            raise ValueError("price must be in [0, 1]")
        if role not in ("maker", "taker"):
            raise ValueError("role must be maker or taker")
        if role == "maker":
            if self.taker_only is True:
                return 0.0
            raise MetadataError("maker_fee_unverified_for_non_taker_only_schedule")
        if self.exponent != 1.0:
            raise MetadataError("unsupported_fee_exponent")
        raw = (
            Decimal(str(shares_v))
            * Decimal(str(self.rate))
            * Decimal(str(price_v))
            * (Decimal("1") - Decimal(str(price_v)))
        )
        if raw <= 0:
            return 0.0
        quantum = Decimal("1").scaleb(-self.round_decimals)
        rounded = raw.quantize(quantum, rounding=ROUND_HALF_UP)
        if rounded == 0:
            rounded = quantum
        return float(rounded)

    def fee_per_share(self, price: float, *, role: str = "taker") -> float:
        if not self.verified or self.rate is None or self.exponent is None \
                or self.taker_only is None:
            raise MetadataError("fee schedule is unverified")
        price_v = _finite(price, "price")
        if price_v < 0.0 or price_v > 1.0:
            raise ValueError("price must be in [0, 1]")
        if role not in ("maker", "taker"):
            raise ValueError("role must be maker or taker")
        if role == "maker":
            if self.taker_only is True:
                return 0.0
            raise MetadataError("maker_fee_unverified_for_non_taker_only_schedule")
        if self.exponent != 1.0:
            raise MetadataError("unsupported_fee_exponent")
        return self.rate * price_v * (1.0 - price_v)


def parse_fee_schedule(
    gamma_market: dict[str, Any], *, round_decimals: int = 5,
) -> FeeSchedule:
    if not isinstance(gamma_market, dict):
        raise MetadataError("gamma market must be a JSON object")
    reasons: list[str] = []
    if gamma_market.get("feesEnabled") is not True:
        reasons.append("fees_enabled_not_true")
    raw = gamma_market.get("feeSchedule")
    if not isinstance(raw, dict):
        reasons.append("fee_schedule_missing")
        return FeeSchedule(None, None, None, None, None, False,
                           tuple(dict.fromkeys(reasons)), round_decimals=round_decimals)
    rate = exponent = rebate = None
    taker_only = raw.get("takerOnly")
    try:
        rate = _finite(raw.get("rate"), "feeSchedule.rate")
        if rate < 0.0 or rate > 1.0:
            raise ValueError("rate out of range")
    except ValueError:
        rate = None
        reasons.append("fee_schedule_invalid_rate")
    try:
        exponent = _finite(raw.get("exponent"), "feeSchedule.exponent")
        if exponent <= 0.0:
            raise ValueError("exponent out of range")
    except ValueError:
        exponent = None
        reasons.append("fee_schedule_invalid_exponent")
    if not isinstance(taker_only, bool):
        taker_only = None
        reasons.append("fee_schedule_invalid_taker_only")
    rebate_raw = raw.get("rebateRate")
    if rebate_raw is not None:
        try:
            rebate = _finite(rebate_raw, "feeSchedule.rebateRate")
            if rebate < 0.0:
                raise ValueError("rebate out of range")
        except ValueError:
            rebate = None
            reasons.append("fee_schedule_invalid_rebate")
    verified = not reasons
    return FeeSchedule(
        True if gamma_market.get("feesEnabled") is True else None,
        rate, exponent, taker_only, rebate, verified,
        tuple(dict.fromkeys(reasons)), round_decimals=round_decimals,
    )


def round_to_tick(
    price: float, tick_size: float, *, side: str = "BUY",
    mode: str = "conservative",
) -> float:
    """Round a probability limit price to a fetched per-market tick size."""
    price_v = _finite(price, "price")
    tick_v = _finite(tick_size, "tick_size")
    if tick_v <= 0.0:
        raise ValueError("tick_size must be positive")
    if price_v < 0.0:
        raise ValueError("price must be non-negative")
    side_u = side.upper() if isinstance(side, str) else side
    if side_u not in ("BUY", "SELL"):
        raise ValueError("side must be BUY or SELL")
    if mode not in ("conservative", "nearest"):
        raise ValueError("mode must be conservative or nearest")
    if mode == "nearest":
        rounding = ROUND_HALF_UP
    elif side_u == "BUY":
        rounding = ROUND_FLOOR
    else:
        rounding = ROUND_CEILING
    units = (Decimal(str(price_v)) / Decimal(str(tick_v))).quantize(
        Decimal("1"), rounding=rounding
    )
    return float(units * Decimal(str(tick_v)))


@dataclass(frozen=True)
class RuleClassification:
    classification: str
    settlement_model: str | None
    twap_lookback_seconds: int | None
    equality_resolves_up: bool
    provisional_start_ref: bool
    rule_verified: bool
    final_twap_verified: bool
    start_twap_verified: bool
    source_verified: bool
    reasons: tuple[str, ...]


def classify_settlement_rule(
    rule_text: Any,
    resolution_source: Any,
    crypto_market_config: Any = None,
    *,
    stream_url: str = DEFAULT_TWAP60_STREAM_URL,
) -> RuleClassification:
    text = re.sub(r"\s+", " ", rule_text.strip().lower()) \
        if isinstance(rule_text, str) else ""
    source = resolution_source.strip().lower() \
        if isinstance(resolution_source, str) else ""
    stream_expected = stream_url.strip().lower() if isinstance(stream_url, str) else ""
    source_verified = (
        "chain.link" in source
        and "btc-usd-twap-60s" in source
        and (not stream_expected or source == stream_expected)
    )
    config_ok = True
    if crypto_market_config is not None:
        cfg = crypto_market_config
        if isinstance(cfg, str):
            try:
                cfg = json.loads(cfg)
            except json.JSONDecodeError:
                cfg = None
        if not isinstance(cfg, dict) or cfg.get("twapEnabled") is not True:
            config_ok = False
        else:
            lookback = cfg.get("twapLookbackSeconds")
            if isinstance(lookback, bool) or lookback != 60:
                config_ok = False

    has_twap = "time-weighted average price" in text or "twap" in text
    has_sixty = "60-second" in text or "60 second" in text
    has_ge = "greater than or equal to" in text
    has_end = "at the end" in text or "end of the specified" in text
    has_beginning = "at the beginning" in text

    final_twap = has_twap and has_sixty and has_ge and has_end
    start_twap = has_twap and has_sixty and has_ge and has_beginning
    if final_twap and start_twap and source_verified and config_ok:
        return RuleClassification(
            "verified", "twap60_final_window", 60, True, False, True,
            True, True, True, (),
        )

    legacy = (
        has_twap and has_ge
        and ("price at the beginning" in text or "beginning of that range" in text)
        and not has_sixty and source_verified and config_ok
    )
    if legacy:
        return RuleClassification(
            "legacy_provisional", "twap60_final_window", 60, True, True, False,
            True, False, True, ("legacy_start_reference_provisional_d4",),
        )

    reasons: list[str] = []
    if not has_twap:
        reasons.append("rule_text_missing_twap_wording")
    if not source_verified:
        reasons.append("resolution_source_unverified")
    if not config_ok:
        reasons.append("crypto_market_config_invalid")
    if has_twap and not has_ge:
        reasons.append("equality_rule_unverified")
    if has_twap and not (final_twap or legacy):
        reasons.append("settlement_rule_not_recognized")
    return RuleClassification(
        "unsupported", None, None, False, False, False,
        final_twap, start_twap, source_verified, tuple(dict.fromkeys(reasons)),
    )


@dataclass(frozen=True)
class MetadataConfig:
    gamma_events_url: str = DEFAULT_GAMMA_EVENTS_URL
    chainlink_twap60_stream_url: str = DEFAULT_TWAP60_STREAM_URL
    fee_round_decimals: int = 5
    reference_asset: str = "btc/usd"
    schema_version: int = 1
    config_version: str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.schema_version, bool) or self.schema_version != 1:
            raise ValueError("unsupported metadata config schema_version")
        for name in ("gamma_events_url", "chainlink_twap60_stream_url"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.startswith("https://") \
                    or any(ch.isspace() for ch in value):
                raise ValueError(f"{name} must be an https URL")
        if isinstance(self.fee_round_decimals, bool) \
                or not isinstance(self.fee_round_decimals, int) \
                or not 0 <= self.fee_round_decimals <= 10:
            raise ValueError("fee_round_decimals must be an integer in [0, 10]")
        if not isinstance(self.reference_asset, str) or not self.reference_asset.strip():
            raise ValueError("reference_asset must be nonempty")
        if self.config_version is not None and (
            not isinstance(self.config_version, str) or not self.config_version.strip()
        ):
            raise ValueError("config_version must be nonempty")


def load_metadata_config(path: str | Path) -> MetadataConfig:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("metadata config must be a JSON object")
    unknown = set(raw) - _METADATA_CONFIG_KEYS
    if unknown:
        raise ValueError(f"unknown metadata config keys: {sorted(unknown)}")
    missing = _METADATA_CONFIG_KEYS - set(raw)
    if missing:
        raise ValueError(f"missing metadata config keys: {sorted(missing)}")
    return MetadataConfig(**raw)


@dataclass(frozen=True)
class MarketMetadata:
    condition_id: str
    slug: str
    window_start: datetime
    close_timestamp: datetime
    expected_close_timestamp: datetime | None
    outcomes: tuple[str, ...]
    token_ids: tuple[str, ...]
    up_token_id: str | None
    down_token_id: str | None
    token_mapping: TokenMapping
    settlement_source: str | None
    rule_text: str | None
    rule_classification: RuleClassification
    settlement_model: str | None
    twap_lookback_seconds: int | None
    equality_resolves_up: bool
    provisional_start_ref: bool
    rule_verified: bool
    fee_schedule: FeeSchedule
    tick_size: float | None
    min_order_size: float | None
    verification: dict[str, bool]
    training_exclude_reasons: tuple[str, ...]
    exclude_reasons: tuple[str, ...]
    disagreements: tuple[dict[str, Any], ...]
    raw_gamma: dict[str, Any]
    raw_clob: tuple[dict[str, Any], ...]
    retrieved_at: datetime
    metadata_status: str
    stratum: str
    verified: bool
    training_eligible: bool

    @property
    def execution_verified(self) -> bool:
        """Whether fetched execution parameters can size an executable order."""
        return bool(
            self.verification.get("token_mapping")
            and self.verification.get("fees")
            and self.verification.get("tick_size")
            and self.verification.get("min_order_size")
            and self.tick_size is not None
            and self.min_order_size is not None
            and self.token_mapping.verified
            and self.fee_schedule.verified
        )

    def to_market_record(self) -> dict[str, Any]:
        rule = self.rule_text or ""
        schedule = self.fee_schedule
        raw = {
            "raw_gamma": self.raw_gamma,
            "clob_payloads": list(self.raw_clob),
            "disagreements": list(self.disagreements),
            "rule_classification": {
                "classification": self.rule_classification.classification,
                "settlement_model": self.rule_classification.settlement_model,
                "twap_lookback_seconds": self.rule_classification.twap_lookback_seconds,
                "equality_resolves_up": self.rule_classification.equality_resolves_up,
                "provisional_start_ref": self.rule_classification.provisional_start_ref,
                "rule_verified": self.rule_classification.rule_verified,
                "reasons": list(self.rule_classification.reasons),
            },
            "verification": dict(self.verification),
            "exclude_reasons": list(self.exclude_reasons),
            "training_exclude_reasons": list(self.training_exclude_reasons),
        }
        return {
            "condition_id": self.condition_id,
            "slug": self.slug,
            "yes_token_id": self.up_token_id,
            "no_token_id": self.down_token_id,
            "start_timestamp": format_utc(self.window_start),
            "settlement_deadline": format_utc(self.close_timestamp),
            "settlement_source": self.settlement_source,
            "rule_text": self.rule_text,
            "rule_text_sha256": hashlib.sha256(rule.encode("utf-8")).hexdigest(),
            "settlement_model": self.settlement_model,
            "twap_lookback_seconds": self.twap_lookback_seconds,
            "equality_resolves_up": int(self.equality_resolves_up),
            "provisional_start_ref": int(self.provisional_start_ref),
            "rule_verified": int(self.rule_verified),
            "token_mapping_verified": int(self.token_mapping.verified),
            "fees_enabled": None if schedule.fees_enabled is None
            else int(schedule.fees_enabled),
            "fee_taker_rate": schedule.rate,
            "fee_maker_rate": 0.0 if schedule.verified and schedule.taker_only
            else None,
            "fee_exponent": schedule.exponent,
            "fee_taker_only": None if schedule.taker_only is None
            else int(schedule.taker_only),
            "fee_rebate_rate": schedule.rebate_rate,
            "tick_size": self.tick_size,
            "min_order_size": self.min_order_size,
            "metadata_status": self.metadata_status,
            "raw_json": json.dumps(raw, separators=(",", ":"), sort_keys=True),
            "first_seen_timestamp": format_utc(self.retrieved_at),
            "last_updated_timestamp": format_utc(self.retrieved_at),
        }

    def to_settlement_market(self):
        from .settlement import SettlementMarket

        return SettlementMarket(
            market_id=self.condition_id,
            window_start=self.window_start,
            close_timestamp=self.close_timestamp,
            settlement_model=self.settlement_model or "",
            equality_resolves_up=self.equality_resolves_up,
            rule_verified=self.rule_verified,
            provisional_start_ref=self.provisional_start_ref,
            twap_lookback_seconds=self.twap_lookback_seconds,
        )


def _clob_disagreement(
    source: str, field: str, clob_value: Any, gamma_value: Any,
    *, note: str,
) -> dict[str, Any]:
    return {
        "source": source,
        "field": field,
        "clob_value": clob_value,
        "gamma_value": gamma_value,
        "authoritative_source": "gamma",
        "used_for_calculation": False,
        "note": note,
    }


def parse_market_metadata(
    gamma_event: dict[str, Any],
    *,
    clob_payloads: Any = None,
    retrieved_at: Any = None,
    config: MetadataConfig | None = None,
) -> MarketMetadata:
    """Parse one Gamma event/market, validate every field, log disagreements."""
    if not isinstance(gamma_event, dict):
        raise MetadataError("gamma event must be a JSON object")
    markets = gamma_event.get("markets")
    if not isinstance(markets, list) or len(markets) != 1 \
            or not isinstance(markets[0], dict):
        raise MetadataError("gamma event must contain exactly one market object")
    cfg = config if config is not None else MetadataConfig()
    if not isinstance(cfg, MetadataConfig):
        raise MetadataError("config must be MetadataConfig")
    retrieved = parse_utc(retrieved_at, field="retrieved_at") if retrieved_at is not None \
        else datetime.now(timezone.utc)
    market = markets[0]
    raw_gamma = copy.deepcopy(gamma_event)
    reasons: list[str] = []
    verification: dict[str, bool] = {}
    disagreements: list[dict[str, Any]] = []

    condition_raw = market.get("conditionId")
    condition_id = condition_raw.strip() if isinstance(condition_raw, str) else ""
    condition_ok = bool(condition_id)
    verification["condition_id"] = condition_ok
    if not condition_ok:
        reasons.append("condition_id_missing")

    slug_raw = market.get("slug") or gamma_event.get("slug")
    slug = slug_raw.strip() if isinstance(slug_raw, str) else ""
    slug_match = _SLUG_RE.fullmatch(slug) if slug else None
    slug_ok = slug_match is not None and int(slug_match.group(1)) > 0
    verification["slug"] = slug_ok
    if not slug_ok:
        reasons.append("slug_invalid")
        now_start = datetime(1970, 1, 1, tzinfo=timezone.utc)
        expected_close: datetime | None = None
    else:
        epoch = int(slug_match.group(1))  # type: ignore[union-attr]
        now_start = datetime.fromtimestamp(epoch, tz=timezone.utc)
        expected_close = now_start + timedelta(seconds=300)

    close_text = market.get("endDate")
    if close_text is None:
        close_text = gamma_event.get("endDate")
    close_timestamp: datetime | None = None
    if isinstance(close_text, str) and close_text.strip():
        try:
            close_timestamp = parse_utc(close_text, field="endDate")
        except ValueError:
            close_timestamp = None
        if close_timestamp is None:
            reasons.append("close_timestamp_invalid")
    else:
        reasons.append("close_timestamp_missing")
    close_ok = close_timestamp is not None and expected_close is not None \
        and close_timestamp == expected_close
    verification["close_timestamp"] = close_ok
    if close_timestamp is not None and expected_close is not None \
            and close_timestamp != expected_close:
        reasons.append("close_timestamp_mismatch")
    event_end = gamma_event.get("endDate")
    if close_timestamp is not None and isinstance(event_end, str) and event_end.strip():
        try:
            event_end_dt = parse_utc(event_end, field="event.endDate")
        except ValueError:
            event_end_dt = None
        if event_end_dt is not None and event_end_dt != close_timestamp:
            disagreements.append(_clob_disagreement(
                "gamma_event_close_timestamp", "event.endDate",
                format_utc(event_end_dt), format_utc(close_timestamp),
                note="market endDate is authoritative within Gamma event",
            ))

    outcomes_raw = market.get("outcomes")
    tokens_raw = market.get("clobTokenIds")
    mapping = validate_token_mapping(
        outcomes_raw if outcomes_raw is not None else [],
        tokens_raw if tokens_raw is not None else [],
        condition_id=condition_id or None,
    )
    verification["token_mapping"] = mapping.verified
    if not mapping.verified:
        reasons.extend(mapping.reasons or ("token_mapping_invalid",))

    rule_raw = market.get("description")
    rule_text = rule_raw.strip() if isinstance(rule_raw, str) and rule_raw.strip() else None
    verification["rule_text"] = rule_text is not None
    if rule_text is None:
        reasons.append("rule_text_missing")
    source_raw = market.get("resolutionSource")
    settlement_source = source_raw.strip() \
        if isinstance(source_raw, str) and source_raw.strip() else None
    verification["resolution_source"] = settlement_source is not None
    if settlement_source is None:
        reasons.append("resolution_source_missing")

    crypto_config = market.get("cryptoMarketConfig")
    if crypto_config is None:
        crypto_config = gamma_event.get("cryptoMarketConfig")
    classification = classify_settlement_rule(
        rule_text or "", settlement_source or "", crypto_config,
        stream_url=cfg.chainlink_twap60_stream_url,
    )
    accepted_rule = classification.classification in ("verified", "legacy_provisional")
    verification["rule_model"] = accepted_rule
    if not accepted_rule:
        reasons.append("settlement_rule_unsupported")
        reasons.extend(classification.reasons)
    provisional = classification.classification == "legacy_provisional"

    schedule = parse_fee_schedule(
        market, round_decimals=cfg.fee_round_decimals
    )
    verification["fees"] = schedule.verified
    if not schedule.verified:
        reasons.extend(schedule.reasons or ("fee_schedule_invalid",))

    tick_size: float | None = None
    try:
        tick_candidate = _finite(market.get("orderPriceMinTickSize"), "tick_size")
        if tick_candidate <= 0.0 or tick_candidate > 1.0:
            raise ValueError("tick size out of range")
        tick_size = tick_candidate
        verification["tick_size"] = True
    except ValueError:
        verification["tick_size"] = False
        reasons.append("tick_size_unavailable")

    min_order_size: float | None = None
    try:
        minimum_candidate = _finite(market.get("orderMinSize"), "min_order_size")
        if minimum_candidate <= 0.0:
            raise ValueError("minimum order size must be positive")
        min_order_size = minimum_candidate
        verification["min_order_size"] = True
    except ValueError:
        verification["min_order_size"] = False
        reasons.append("min_order_size_unavailable")

    if clob_payloads is None:
        clob_list: list[Any] = []
    elif isinstance(clob_payloads, dict):
        clob_list = [clob_payloads]
    elif isinstance(clob_payloads, (list, tuple)):
        clob_list = list(clob_payloads)
    else:
        raise MetadataError("clob_payloads must be a dict or sequence of dicts")
    raw_clob: list[dict[str, Any]] = []
    for index, payload in enumerate(clob_list):
        if not isinstance(payload, dict):
            raise MetadataError(f"clob payload {index} must be a JSON object")
        raw_clob.append(copy.deepcopy(payload))
        if "end_date_iso" in payload:
            clob_end_text = payload.get("end_date_iso")
            clob_end_dt: datetime | None = None
            if isinstance(clob_end_text, str) and clob_end_text.strip():
                try:
                    clob_end_dt = parse_utc(clob_end_text, field="end_date_iso")
                except ValueError:
                    clob_end_dt = None
            if clob_end_dt is None or close_timestamp is None \
                    or clob_end_dt != close_timestamp:
                disagreements.append(_clob_disagreement(
                    "clob_end_date_iso", "end_date_iso", clob_end_text,
                    format_utc(close_timestamp) if close_timestamp else None,
                    note="banned legacy CLOB close field; Gamma endDate used",
                ))
        for key in ("maker_base_fee", "taker_base_fee",
                    "makerBaseFee", "takerBaseFee"):
            if key in payload and payload.get(key) is not None:
                disagreements.append(_clob_disagreement(
                    "clob_legacy_base_fee", key, payload.get(key),
                    schedule.rate,
                    note="banned legacy base-fee field; Gamma feeSchedule used",
                ))
        for key in ("minimum_order_size", "minOrderSize"):
            if key in payload and payload.get(key) is not None:
                clob_min = payload.get(key)
                if min_order_size is None or _finite_or_none(clob_min) != min_order_size:
                    disagreements.append(_clob_disagreement(
                        "clob_minimum_order_size", key, clob_min,
                        min_order_size,
                        note="banned CLOB minimum; fetched Gamma orderMinSize used",
                    ))
        for key in ("minimum_tick_size", "minTickSize"):
            if key in payload and payload.get(key) is not None:
                clob_tick = payload.get(key)
                if tick_size is None or _finite_or_none(clob_tick) != tick_size:
                    disagreements.append(_clob_disagreement(
                        "clob_minimum_tick_size", key, clob_tick,
                        tick_size,
                        note="banned CLOB tick; fetched Gamma tick size used",
                    ))

    training_exclude = tuple(dict.fromkeys(reasons))
    training_eligible = bool(accepted_rule and not training_exclude)
    verified = bool(
        training_eligible and classification.classification == "verified"
        and not provisional
    )
    stratum = "verified" if verified else (
        "legacy_provisional" if provisional and training_eligible else "unverified"
    )
    exclude_reasons = list(training_exclude)
    if provisional:
        exclude_reasons.append("legacy_start_reference_provisional")
    final_exclude = tuple(dict.fromkeys(exclude_reasons))
    if verified:
        metadata_status = "phase2_verified"
    elif provisional and training_eligible:
        metadata_status = "phase2_legacy_provisional"
    else:
        metadata_status = "phase2_unverified"

    close_final = close_timestamp if close_timestamp is not None else now_start
    return MarketMetadata(
        condition_id=condition_id,
        slug=slug,
        window_start=now_start,
        close_timestamp=close_final,
        expected_close_timestamp=expected_close,
        outcomes=mapping.outcomes,
        token_ids=mapping.token_ids,
        up_token_id=mapping.up_token_id,
        down_token_id=mapping.down_token_id,
        token_mapping=mapping,
        settlement_source=settlement_source,
        rule_text=rule_text,
        rule_classification=classification,
        settlement_model=classification.settlement_model,
        twap_lookback_seconds=(
            int(classification.twap_lookback_seconds)
            if classification.twap_lookback_seconds is not None else None
        ),
        equality_resolves_up=bool(classification.equality_resolves_up),
        provisional_start_ref=provisional,
        rule_verified=bool(classification.rule_verified),
        fee_schedule=schedule,
        tick_size=tick_size,
        min_order_size=min_order_size,
        verification=verification,
        training_exclude_reasons=training_exclude,
        exclude_reasons=final_exclude,
        disagreements=tuple(disagreements),
        raw_gamma=raw_gamma,
        raw_clob=tuple(raw_clob),
        retrieved_at=retrieved,
        metadata_status=metadata_status,
        stratum=stratum,
        verified=verified,
        training_eligible=training_eligible,
    )


def _finite_or_none(value: Any) -> float | None:
    try:
        return _finite(value, "value")
    except ValueError:
        return None


class MarketMetadataService:
    """Public Gamma metadata fetch; GET only, per-market strict validation."""

    def __init__(
        self, client: Any, config: MetadataConfig | None = None,
    ) -> None:
        if client is None or not callable(getattr(client, "get", None)):
            raise MetadataError("client must expose a GET callable")
        self.client = client
        self.config = config if config is not None else MetadataConfig()
        if not isinstance(self.config, MetadataConfig):
            raise MetadataError("config must be MetadataConfig")

    def fetch(
        self,
        slug: str,
        *,
        clob_payloads: Any = None,
        retrieved_at: Any = None,
        timeout: float = 10.0,
    ) -> MarketMetadata:
        if not isinstance(slug, str):
            raise MetadataError("market slug must be a string")
        match = _SLUG_RE.fullmatch(slug.strip())
        if match is None or int(match.group(1)) <= 0:
            raise MetadataError(f"invalid BTC 5-minute market slug: {slug!r}")
        response = self.client.get(
            self.config.gamma_events_url,
            params={"slug": slug, "limit": 1},
            timeout=timeout,
        )
        raise_for_status = getattr(response, "raise_for_status", None)
        if callable(raise_for_status):
            raise_for_status()
        payload = response.json()
        if isinstance(payload, dict):
            events = [payload]
        elif isinstance(payload, list):
            events = payload
        else:
            raise MetadataError("gamma events response must be a list or object")
        selected: dict[str, Any] | None = None
        for event in events:
            if not isinstance(event, dict):
                continue
            markets = event.get("markets")
            if not isinstance(markets, list):
                continue
            for market in markets:
                if isinstance(market, dict) \
                        and (market.get("slug") == slug
                             or event.get("slug") == slug):
                    selected = event
                    break
            if selected is not None:
                break
        if selected is None:
            raise MetadataError(f"no Gamma market found for slug {slug!r}")
        return parse_market_metadata(
            selected,
            clob_payloads=clob_payloads,
            retrieved_at=retrieved_at,
            config=self.config,
        )
