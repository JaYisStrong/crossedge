"""Paper-only archived replay foundation (Phase 2).

Reads verified public raw archives under ``data/v2/raw/archives/polydata5``
without any authenticated access, credential handling, live fallback, or
network use.  The holout guard is called before any archive path is opened or
listed.  A verified missing archive is recorded explicitly: in particular, a
missing ``BTC_rtds`` archive for ``2026-11-28`` excludes only RTDS-dependent
checks for that date while keeping CLOB replay active.
"""

from __future__ import annotations

import gzip
import json
import math
import re
from dataclasses import dataclass
from datetime import date as date_type, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping

from .holdout import HoldoutGuard
from .timeutil import format_utc, parse_utc

__all__ = [
    "ReplayError", "ArchiveFileAudit", "ArchiveDateAudit",
    "ArchiveAvailabilityAudit", "audit_archive_availability",
    "RawEnvelope", "iter_raw_envelopes", "ClobReplayMessage",
    "iter_clob_messages", "ReplayBookState", "RTDSObservation",
    "iter_rtds_observations", "filter_available_as_of",
]

RTDS_TOPIC_CHANNELS = {
    "crypto_prices_chainlink": "chainlink_btc_usd",
    "crypto_prices_twap_sixty": "chainlink_twap60",
    "crypto_prices_twap_thirty": "chainlink_twap30",
}
_RTDS_CHANNELS = frozenset(RTDS_TOPIC_CHANNELS.values())
_RECV_TS_RE = re.compile(r'^\s*\{\s*"recv_ts"\s*:\s*([0-9.eE+-]+)')


class ReplayError(ValueError):
    """Malformed archive content encountered during paper replay."""


def _finite(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ReplayError(f"{field} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ReplayError(f"{field} must be finite")
    return number


def _epoch_seconds(value: Any, field: str) -> datetime:
    if isinstance(value, str):
        try:
            return parse_utc(value, field=field)
        except ValueError as exc:
            raise ReplayError(f"{field}: invalid timestamp") from exc
    seconds = _finite(value, field)
    try:
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    except (OverflowError, OSError, ValueError) as exc:
        raise ReplayError(f"{field}: invalid epoch timestamp") from exc


def _ms_timestamp(value: Any, field: str) -> datetime:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ReplayError(f"{field}: missing millisecond timestamp")
    try:
        millis = float(value)
    except (TypeError, ValueError) as exc:
        raise ReplayError(f"{field}: invalid millisecond timestamp") from exc
    if not math.isfinite(millis):
        raise ReplayError(f"{field}: invalid millisecond timestamp")
    try:
        return datetime.fromtimestamp(millis / 1000.0, tz=timezone.utc)
    except (OverflowError, OSError, ValueError) as exc:
        raise ReplayError(f"{field}: invalid millisecond timestamp") from exc


@dataclass(frozen=True)
class ArchiveFileAudit:
    date: str
    coin: str
    available: bool
    verified: bool
    reasons: tuple[str, ...]
    bytes: int | None
    lines: int | None
    sha256: str | None
    path: str
    rtds_dependent_checks_eligible: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "date": self.date,
            "coin": self.coin,
            "available": self.available,
            "verified": self.verified,
            "rtds_dependent_checks_eligible": self.rtds_dependent_checks_eligible,
            "reasons": list(self.reasons),
            "bytes": self.bytes,
            "lines": self.lines,
            "sha256": self.sha256,
            "path": self.path,
        }


def _audit_archive_file(
    archive_root: Path,
    date: str,
    coin: str,
    manifest_files: Mapping[str, Any],
    manifest_reasons: tuple[str, ...],
) -> ArchiveFileAudit:
    path = archive_root / date / f"{coin}.jsonl.gz"
    entry = manifest_files.get(coin)
    reasons: list[str] = list(manifest_reasons)
    if not isinstance(entry, dict):
        reasons.append("missing_from_manifest")
        return ArchiveFileAudit(
            date=date, coin=coin, available=False, verified=False,
            reasons=tuple(dict.fromkeys(reasons)), bytes=None, lines=None,
            sha256=None, path=str(path), rtds_dependent_checks_eligible=False,
        )
    entry_verified = entry.get("verified") is True
    if not entry_verified:
        reasons.append("manifest_not_verified")
    expected_bytes = entry.get("bytes")
    lines = entry.get("lines")
    sha256 = entry.get("sha256")
    if isinstance(expected_bytes, bool) or not isinstance(expected_bytes, int) \
            or expected_bytes < 0:
        reasons.append("manifest_bytes_invalid")
    if isinstance(lines, bool) or not isinstance(lines, int) or lines < 0:
        reasons.append("manifest_lines_invalid")
    if not isinstance(sha256, str) or len(sha256) != 64:
        reasons.append("manifest_sha256_invalid")
    size: int | None = None
    if not path.is_file():
        reasons.append("file_missing")
    else:
        size = path.stat().st_size
        if isinstance(expected_bytes, int) and not isinstance(expected_bytes, bool) \
                and size != expected_bytes:
            reasons.append("size_mismatch")
    unique = tuple(dict.fromkeys(reasons))
    available = bool(not unique)
    verified = bool(entry_verified and available)
    eligible = bool(coin == "BTC_rtds" and available and verified)
    return ArchiveFileAudit(
        date=date, coin=coin, available=available, verified=verified,
        reasons=unique, bytes=size if size is not None else entry.get("bytes"),
        lines=lines if isinstance(lines, int) else None,
        sha256=sha256 if isinstance(sha256, str) else None,
        path=str(path), rtds_dependent_checks_eligible=eligible,
    )


@dataclass(frozen=True)
class ArchiveDateAudit:
    date: str
    clob: ArchiveFileAudit
    rtds: ArchiveFileAudit

    @property
    def clob_archive_active(self) -> bool:
        return bool(self.clob.available and self.clob.verified)

    @property
    def rtds_archive_active(self) -> bool:
        return bool(self.rtds.available and self.rtds.verified)

    @property
    def rtds_dependent_checks_eligible(self) -> bool:
        return self.rtds.rtds_dependent_checks_eligible

    @property
    def excluded_from_rtds_checks(self) -> bool:
        return not self.rtds_dependent_checks_eligible

    @property
    def excluded_checks(self) -> tuple[str, ...]:
        if self.excluded_from_rtds_checks:
            return ("rtds_dependent",)
        return ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "date": self.date,
            "clob": self.clob.to_dict(),
            "rtds": self.rtds.to_dict(),
            "clob_archive_active": self.clob_archive_active,
            "rtds_archive_active": self.rtds_archive_active,
            "rtds_dependent_checks_eligible": self.rtds_dependent_checks_eligible,
            "excluded_from_rtds_checks": self.excluded_from_rtds_checks,
            "excluded_checks": list(self.excluded_checks),
        }


@dataclass(frozen=True)
class ArchiveAvailabilityAudit:
    schema_version: int
    generated_at: datetime
    dates: tuple[ArchiveDateAudit, ...]

    @property
    def excluded_from_rtds_dependent_checks(self) -> tuple[str, ...]:
        return tuple(
            day.date for day in self.dates if day.excluded_from_rtds_checks
        )

    @property
    def clob_active_dates(self) -> tuple[str, ...]:
        return tuple(day.date for day in self.dates if day.clob_archive_active)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "generated_at": format_utc(self.generated_at),
            "dates": [day.to_dict() for day in self.dates],
            "excluded_from_rtds_dependent_checks": list(
                self.excluded_from_rtds_dependent_checks
            ),
            "clob_active_dates": list(self.clob_active_dates),
            "notes": {
                "paper_only": True,
                "auth_fetch": False,
                "feed_substitution": False,
                "missing_rtds_scope": (
                    "exclude only RTDS-dependent checks for dates without a "
                    "verified BTC_rtds archive; keep CLOB replay active"
                ),
            },
        }


def audit_archive_availability(
    paths: Any,
    guard: HoldoutGuard,
    dates: Iterable[str] | None = None,
    *,
    generated_at: Any = None,
) -> ArchiveAvailabilityAudit:
    """Audit verified archive presence; fails closed before any path access."""
    if not isinstance(guard, HoldoutGuard):
        raise ValueError("guard must be HoldoutGuard")
    if dates is None:
        dates = ("2026-09-15", "2026-09-16", "2026-09-17",
                 "2026-09-18", "2026-09-19", "2026-11-28")
    raw_dates = list(dates)
    if not raw_dates:
        raise ValueError("dates must be nonempty")
    # Validate every date and enforce holdout before touching directories.
    normalized: list[str] = []
    for value in raw_dates:
        if not isinstance(value, str):
            raise ValueError("archive dates must be ISO date strings")
        try:
            normalized_date = date_type.fromisoformat(value).isoformat()
        except ValueError as exc:
            raise ValueError(f"invalid archive date: {value!r}") from exc
        guard.require_allowed(normalized_date)
        normalized.append(normalized_date)
    audit_ts = parse_utc(generated_at, field="generated_at") \
        if generated_at is not None else datetime.now(timezone.utc)
    archive_root = Path(paths.archives) / "polydata5"
    day_audits: list[ArchiveDateAudit] = []
    for raw_date in sorted(set(normalized)):
        guard.require_allowed(raw_date)
        directory = archive_root / raw_date
        manifest_path = directory / "archive_manifest.json"
        manifest_files: Mapping[str, Any] = {}
        manifest_reasons: tuple[str, ...] = ()
        if not manifest_path.is_file():
            manifest_reasons = ("manifest_missing",)
        else:
            try:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                manifest = None
                manifest_reasons = ("manifest_invalid",)
            if isinstance(manifest, dict):
                if manifest.get("date") not in (None, raw_date):
                    manifest_reasons = ("manifest_date_mismatch",)
                files = manifest.get("files")
                if isinstance(files, dict):
                    manifest_files = files
                else:
                    manifest_reasons = manifest_reasons + ("manifest_files_invalid",)
            elif manifest is not None:
                manifest_reasons = ("manifest_invalid",)
        clob = _audit_archive_file(
            archive_root, raw_date, "BTC_clob", manifest_files, manifest_reasons
        )
        rtds = _audit_archive_file(
            archive_root, raw_date, "BTC_rtds", manifest_files, manifest_reasons
        )
        day_audits.append(ArchiveDateAudit(raw_date, clob, rtds))
    return ArchiveAvailabilityAudit(1, audit_ts, tuple(day_audits))


@dataclass(frozen=True)
class RawEnvelope:
    line_number: int
    received_timestamp: datetime
    event: str | None
    raw: Any
    metadata: dict[str, Any]


def _cutoff_seconds(value: Any, field: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ReplayError(f"{field} must be timezone-aware")
        return value.timestamp()
    try:
        return _epoch_seconds(value, field).timestamp()
    except ReplayError:
        raise
    except Exception as exc:
        raise ReplayError(f"{field}: invalid timestamp") from exc


def iter_raw_envelopes(
    path: str | Path, guard: HoldoutGuard, date: str,
    *,
    start_timestamp: Any = None,
    end_timestamp: Any = None,
) -> Iterator[RawEnvelope]:
    """Yield raw envelopes, optionally inside a half-open causal time range.

    Lines outside the range are skipped by their envelope receive timestamp
    without being JSON-parsed, which keeps bounded training replay cheap while
    the holdout guard is still enforced before the archive path is opened.
    """
    guard.require_allowed(date)
    start = _cutoff_seconds(start_timestamp, "start_timestamp")
    end = _cutoff_seconds(end_timestamp, "end_timestamp")
    if start is not None and end is not None and end < start:
        raise ReplayError("end_timestamp must not precede start_timestamp")
    archive_path = Path(path)
    with gzip.open(archive_path, "rt", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            text = line.strip()
            if not text:
                continue
            if start is not None or end is not None:
                match = _RECV_TS_RE.match(text)
                if match is not None:
                    try:
                        received_seconds = float(match.group(1))
                    except ValueError:
                        received_seconds = None
                    if received_seconds is not None:
                        if start is not None and received_seconds < start:
                            continue
                        if end is not None and received_seconds >= end:
                            break
            try:
                envelope = json.loads(text)
            except json.JSONDecodeError as exc:
                raise ReplayError(
                    f"malformed raw archive JSON at line {line_number}"
                ) from exc
            if not isinstance(envelope, dict):
                raise ReplayError(f"raw envelope line {line_number} is not an object")
            if "recv_ts" not in envelope:
                raise ReplayError(
                    f"raw envelope line {line_number} missing recv_ts"
                )
            received = _epoch_seconds(envelope.get("recv_ts"), "recv_ts")
            raw = envelope.get("raw")
            if isinstance(raw, str):
                try:
                    raw = json.loads(raw)
                except json.JSONDecodeError:
                    pass
            metadata = {
                key: value for key, value in envelope.items()
                if key not in ("recv_ts", "raw", "event")
            }
            event = envelope.get("event")
            yield RawEnvelope(
                line_number=line_number,
                received_timestamp=received,
                event=event if isinstance(event, str) else (
                    str(event) if event is not None else None
                ),
                raw=raw,
                metadata=metadata,
            )


@dataclass(frozen=True)
class ClobReplayMessage:
    line_number: int
    received_timestamp: datetime
    event_type: str
    payload: dict[str, Any]
    message_timestamp: datetime | None


def iter_clob_messages(
    path: str | Path, guard: HoldoutGuard, date: str,
    *,
    start_timestamp: Any = None,
    end_timestamp: Any = None,
) -> Iterator[ClobReplayMessage]:
    guard.require_allowed(date)
    for envelope in iter_raw_envelopes(
        path, guard, date,
        start_timestamp=start_timestamp, end_timestamp=end_timestamp,
    ):
        if envelope.event is not None or envelope.raw is None:
            continue
        raw = envelope.raw
        frames = raw if isinstance(raw, list) else [raw]
        for payload in frames:
            if not isinstance(payload, dict):
                raise ReplayError(
                    f"malformed CLOB payload at line {envelope.line_number}"
                )
            event_type = payload.get("event_type")
            if not isinstance(event_type, str) or not event_type:
                raise ReplayError(
                    f"CLOB payload missing event_type at line {envelope.line_number}"
                )
            message_ts: datetime | None = None
            if payload.get("timestamp") is not None:
                message_ts = _ms_timestamp(
                    payload.get("timestamp"),
                    f"clob timestamp line {envelope.line_number}",
                )
            yield ClobReplayMessage(
                line_number=envelope.line_number,
                received_timestamp=envelope.received_timestamp,
                event_type=event_type,
                payload=payload,
                message_timestamp=message_ts,
            )


def _clob_number(value: Any, field: str) -> float:
    if isinstance(value, bool):
        raise ReplayError(f"{field} must be a finite number")
    if isinstance(value, str):
        try:
            number = float(value.strip())
        except ValueError as exc:
            raise ReplayError(f"{field} must be a finite number") from exc
    elif isinstance(value, (int, float)):
        number = float(value)
    else:
        raise ReplayError(f"{field} must be a finite number")
    if not math.isfinite(number):
        raise ReplayError(f"{field} must be finite")
    return number


class ReplayBookState:
    """Deterministic historical L2 book reconstruction from CLOB frames."""

    def __init__(self) -> None:
        self._books: dict[str, dict[str, dict[float, float]]] = {}
        self.last_trades: dict[str, tuple[float, float]] = {}
        self.tick_sizes: dict[str, float] = {}

    def _book(self, asset_id: str) -> dict[str, dict[float, float]]:
        return self._books.setdefault(
            asset_id, {"bids": {}, "asks": {}}
        )

    @staticmethod
    def _level(level: Any, *, side: str, asset_id: str) -> tuple[float, float]:
        if not isinstance(level, dict):
            raise ReplayError("CLOB price level must be an object")
        price = _clob_number(level.get("price"), f"{asset_id} price")
        size = _clob_number(level.get("size"), f"{asset_id} size")
        if price < 0.0 or price > 1.0:
            raise ReplayError("CLOB price outside [0, 1]")
        if size < 0.0:
            raise ReplayError("CLOB size must be non-negative")
        return price, size

    def apply(self, message: ClobReplayMessage) -> None:
        if not isinstance(message, ClobReplayMessage):
            raise ReplayError("apply expects ClobReplayMessage")
        payload = message.payload
        event_type = message.event_type
        if event_type == "book":
            asset_id = payload.get("asset_id")
            if not isinstance(asset_id, str) or not asset_id:
                raise ReplayError("book payload missing asset_id")
            bids = payload.get("bids")
            asks = payload.get("asks")
            if not isinstance(bids, list) or not isinstance(asks, list):
                raise ReplayError("book payload requires bids and asks lists")
            bid_book: dict[float, float] = {}
            ask_book: dict[float, float] = {}
            for level in bids:
                price, size = self._level(level, side="bids", asset_id=asset_id)
                if size > 0.0:
                    bid_book[price] = size
            for level in asks:
                price, size = self._level(level, side="asks", asset_id=asset_id)
                if size > 0.0:
                    ask_book[price] = size
            self._books[asset_id] = {"bids": bid_book, "asks": ask_book}
            return
        if event_type == "price_change":
            changes = payload.get("price_changes")
            if not isinstance(changes, list):
                raise ReplayError("price_change payload requires price_changes list")
            for change in changes:
                if not isinstance(change, dict):
                    raise ReplayError("price change entry must be an object")
                asset_id = change.get("asset_id")
                if not isinstance(asset_id, str) or not asset_id:
                    raise ReplayError("price change missing asset_id")
                side_raw = change.get("side")
                side = side_raw.upper() if isinstance(side_raw, str) else ""
                if side in ("BUY", "BID"):
                    side_name = "bids"
                elif side in ("SELL", "ASK"):
                    side_name = "asks"
                else:
                    raise ReplayError(f"invalid CLOB side: {side_raw!r}")
                price, size = self._level(
                    change, side=side_name, asset_id=asset_id
                )
                book = self._book(asset_id)[side_name]
                if size == 0.0:
                    book.pop(price, None)
                else:
                    book[price] = size
            return
        if event_type == "tick_size_change":
            asset_id = payload.get("asset_id")
            if not isinstance(asset_id, str) or not asset_id:
                raise ReplayError("tick_size_change missing asset_id")
            new_tick = _clob_number(payload.get("new_tick_size"), "new_tick_size")
            old_tick = payload.get("old_tick_size")
            if old_tick is not None:
                _clob_number(old_tick, "old_tick_size")
            if new_tick <= 0.0 or new_tick > 1.0:
                raise ReplayError("new_tick_size must be in (0, 1]")
            if asset_id in self.tick_sizes \
                    and self.tick_sizes[asset_id] != new_tick:
                raise ReplayError("tick_size_change does not match prior tick")
            self.tick_sizes[asset_id] = new_tick
            return
        if event_type == "last_trade_price":
            asset_id = payload.get("asset_id")
            if not isinstance(asset_id, str) or not asset_id:
                raise ReplayError("last_trade_price missing asset_id")
            price = _clob_number(payload.get("price"), "trade price")
            if price < 0.0 or price > 1.0:
                raise ReplayError("trade price outside [0, 1]")
            size_raw = payload.get("size")
            size = _clob_number(size_raw, "trade size") if size_raw is not None else 0.0
            if size < 0.0:
                raise ReplayError("trade size must be non-negative")
            self.last_trades[asset_id] = (price, size)
            return
        raise ReplayError(f"unsupported CLOB event_type: {event_type!r}")

    def best_bid(self, asset_id: str) -> float | None:
        bids = self._books.get(asset_id, {}).get("bids", {})
        return max(bids) if bids else None

    def best_ask(self, asset_id: str) -> float | None:
        asks = self._books.get(asset_id, {}).get("asks", {})
        return min(asks) if asks else None

    def tick_size(self, asset_id: str) -> float | None:
        return self.tick_sizes.get(asset_id)

    def levels(self, asset_id: str) -> dict[str, dict[float, float]]:
        book = self._books.get(asset_id)
        if book is None:
            return {"bids": {}, "asks": {}}
        return {
            "bids": dict(sorted(book["bids"].items(), reverse=True)),
            "asks": dict(sorted(book["asks"].items())),
        }


@dataclass(frozen=True)
class RTDSObservation:
    date: str
    line_number: int
    topic: str
    channel: str
    symbol: str
    value: float
    payload_timestamp: datetime
    message_timestamp: datetime
    received_timestamp: datetime
    window_seconds: float | None = None


def iter_rtds_observations(
    path: str | Path,
    guard: HoldoutGuard,
    date: str,
    *,
    channels: Iterable[str] | None = None,
) -> Iterator[RTDSObservation]:
    guard.require_allowed(date)
    selected: frozenset[str]
    if channels is None:
        selected = _RTDS_CHANNELS
    else:
        selected = frozenset(channels)
        if not selected or not selected <= _RTDS_CHANNELS:
            raise ValueError("channels must be known Chainlink channels")
    for envelope in iter_raw_envelopes(path, guard, date):
        if envelope.event is not None or envelope.raw is None:
            continue
        raw = envelope.raw
        if not isinstance(raw, dict):
            continue
        if raw.get("type") != "update":
            # Includes subscribe confirmations and provider error notices.
            continue
        topic = raw.get("topic")
        channel = RTDS_TOPIC_CHANNELS.get(topic) if isinstance(topic, str) else None
        if channel is None or channel not in selected:
            continue
        payload = raw.get("payload")
        if not isinstance(payload, dict):
            raise ReplayError(
                f"RTDS update line {envelope.line_number} missing payload object"
            )
        symbol = payload.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            raise ReplayError(
                f"RTDS update line {envelope.line_number} missing symbol"
            )
        if symbol.strip().lower() != "btc/usd":
            continue
        value = _finite(payload.get("value"), "rtds value")
        if value <= 0.0:
            raise ReplayError("RTDS value must be positive")
        payload_ts = _ms_timestamp(
            payload.get("timestamp"),
            f"rtds payload timestamp line {envelope.line_number}",
        )
        message_ts = _ms_timestamp(
            raw.get("timestamp"),
            f"rtds message timestamp line {envelope.line_number}",
        )
        window_raw = payload.get("window_s")
        window: float | None = None
        if window_raw is not None:
            window = _finite(window_raw, "rtds window_s")
            if window <= 0.0:
                raise ReplayError("RTDS window_s must be positive")
        yield RTDSObservation(
            date=date,
            line_number=envelope.line_number,
            topic=topic,
            channel=channel,
            symbol=symbol.strip(),
            value=value,
            payload_timestamp=payload_ts,
            message_timestamp=message_ts,
            received_timestamp=envelope.received_timestamp,
            window_seconds=window,
        )


def filter_available_as_of(
    observations: Iterable[RTDSObservation], as_of: Any,
) -> tuple[RTDSObservation, ...]:
    cutoff = parse_utc(as_of, field="as_of")
    selected = []
    for observation in observations:
        if not isinstance(observation, RTDSObservation):
            raise ValueError("observations must be RTDSObservation instances")
        if observation.received_timestamp <= cutoff:
            selected.append(observation)
    selected.sort(
        key=lambda obs: (
            obs.received_timestamp, obs.line_number, obs.channel,
        )
    )
    return tuple(selected)
