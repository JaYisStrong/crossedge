"""Canonical event schema, validation, duplicate detection, and ordering."""

from __future__ import annotations

import hashlib
import json
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .timeutil import TimestampError, format_utc, parse_utc

SCHEMA_VERSION = 1

# Canonical source names. Venue-specific payloads stay in ``payload``.
SOURCES = frozenset({
    "binance",
    "coinbase",
    "polymarket",
    "chainlink",
    "system",
})

QUALITY_STATUSES = frozenset({"ok", "degraded", "invalid"})

# Machine-readable data-quality flags used by the recorder.
FLAG_SOURCE_TS_MISSING = "source_timestamp_missing"
FLAG_OUT_OF_ORDER = "out_of_order_source_timestamp"
FLAG_SOURCE_TS_FUTURE = "source_timestamp_after_received"
FLAG_SOURCE_TS_STALE = "source_timestamp_stale"
FLAG_DUPLICATE = "duplicate"
FLAG_BAD_FRAME = "bad_frame"
FLAG_GAP = "gap"
FLAG_CLOCK_OFFSET_WARNING = "clock_offset_warning"


class SchemaError(ValueError):
    """Raised when an event does not satisfy the canonical event contract."""


def payload_to_json(payload: Any) -> str:
    """Deterministic, NaN-safe JSON for canonical payloads and fingerprints."""
    try:
        return json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise SchemaError(f"payload is not JSON serializable: {exc}") from exc


@dataclass(frozen=True)
class NormalizedEvent:
    """A venue message normalized by a source adapter before envelope creation."""

    source: str
    channel: str
    payload: Any
    source_timestamp: datetime | None = None
    market_id: str | None = None
    dedupe_key: str | None = None
    quality_flags: tuple[str, ...] = ()


@dataclass(frozen=True)
class CanonicalEvent:
    """The canonical stored event contract required by the v2.0 specification.

    ``source_timestamp`` may be None when the venue does not provide one; the
    recorder must then flag the event. It is never filled with wall-clock time.
    """

    event_id: str
    source: str
    channel: str
    market_id: str | None
    source_timestamp: datetime | None
    received_timestamp: datetime
    ingestion_timestamp: datetime
    payload: Any
    data_quality_status: str
    quality_flags: tuple[str, ...] = ()
    schema_version: int = SCHEMA_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.event_id, str) or not self.event_id:
            raise SchemaError("event_id must be a non-empty string")
        if self.source not in SOURCES:
            raise SchemaError(f"unknown source {self.source!r}")
        if not isinstance(self.channel, str) or not self.channel:
            raise SchemaError("channel must be a non-empty string")
        if self.market_id is not None and not isinstance(self.market_id, str):
            raise SchemaError("market_id must be a string or None")
        if self.data_quality_status not in QUALITY_STATUSES:
            raise SchemaError(
                f"data_quality_status must be one of {sorted(QUALITY_STATUSES)}")
        if self.schema_version != SCHEMA_VERSION:
            raise SchemaError(
                f"schema_version must be {SCHEMA_VERSION}, got {self.schema_version}")
        try:
            source = (None if self.source_timestamp is None
                      else parse_utc(self.source_timestamp, field="source_timestamp"))
            received = parse_utc(self.received_timestamp, field="received_timestamp")
            ingestion = parse_utc(self.ingestion_timestamp, field="ingestion_timestamp")
        except TimestampError as exc:
            raise SchemaError(str(exc)) from exc
        if ingestion < received:
            raise SchemaError("ingestion_timestamp must not precede received_timestamp")
        flags = self.quality_flags
        if isinstance(flags, list):
            flags = tuple(flags)
        if not isinstance(flags, tuple) or not all(
                isinstance(flag, str) and flag for flag in flags):
            raise SchemaError("quality_flags must be a tuple of non-empty strings")
        payload_to_json(self.payload)  # validates JSON serializability
        object.__setattr__(self, "source_timestamp", source)
        object.__setattr__(self, "received_timestamp", received)
        object.__setattr__(self, "ingestion_timestamp", ingestion)
        object.__setattr__(self, "quality_flags", flags)

    def to_row(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "source": self.source,
            "channel": self.channel,
            "market_id": self.market_id,
            "source_timestamp": self.source_timestamp,
            "received_timestamp": self.received_timestamp,
            "ingestion_timestamp": self.ingestion_timestamp,
            "payload": payload_to_json(self.payload),
            "data_quality_status": self.data_quality_status,
            "quality_flags": list(self.quality_flags),
            "schema_version": self.schema_version,
        }


def compute_event_id(
    source: str,
    channel: str,
    source_timestamp: datetime | None,
    payload: Any,
    *,
    market_id: str | None = None,
    dedupe_key: str | None = None,
) -> str:
    """Deterministic event identifier used for duplicate detection.

    Two deliveries of the same venue message produce the same ID, independent
    of local receipt or ingestion time. Explicit venue IDs (when available)
    should be supplied via ``dedupe_key`` so that repeated identical payloads
    from distinct events remain distinguishable when the venue has IDs.
    """
    try:
        source_iso = None if source_timestamp is None else format_utc(source_timestamp)
    except TimestampError as exc:
        raise SchemaError(str(exc)) from exc
    material = {
        "source": source,
        "channel": channel,
        "market_id": market_id,
        "source_timestamp": source_iso,
        "dedupe_key": dedupe_key,
        "payload": payload,
    }
    encoded = payload_to_json(material).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class DuplicateDetector:
    """Bounded in-memory detector for redelivered messages.

    Raw frames are always preserved; this only prevents a duplicate from being
    emitted as a second canonical event (and records the duplicate as rejected).
    """

    def __init__(self, max_entries: int = 200_000):
        if isinstance(max_entries, bool) or not isinstance(max_entries, int) \
                or max_entries <= 0:
            raise ValueError("max_entries must be a positive integer")
        self.max_entries = max_entries
        self._seen: "OrderedDict[str, None]" = OrderedDict()

    def __len__(self) -> int:
        return len(self._seen)

    def is_new(self, key: str) -> bool:
        if not isinstance(key, str) or not key:
            raise ValueError("duplicate key must be a non-empty string")
        if key in self._seen:
            self._seen.move_to_end(key)
            return False
        self._seen[key] = None
        while len(self._seen) > self.max_entries:
            self._seen.popitem(last=False)
        return True


class OutOfOrderTracker:
    """Tracks latest source timestamp per (source, channel) without dropping."""

    def __init__(self) -> None:
        self._latest: dict[tuple[str, str], datetime] = {}

    def observe(self, source: str, channel: str,
                source_timestamp: datetime | None) -> bool:
        """Record a timestamp and return True when it is older than the latest."""
        if source_timestamp is None:
            return False
        ts = parse_utc(source_timestamp, field="source_timestamp")
        key = (source, channel)
        latest = self._latest.get(key)
        if latest is not None and ts < latest:
            return True
        if latest is None or ts > latest:
            self._latest[key] = ts
        return False
