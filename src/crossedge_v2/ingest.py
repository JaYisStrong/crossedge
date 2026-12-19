"""Raw-first public-feed ingestion into raw archive, Parquet, and SQLite logs.

Order of operations for every delivery:
1. Fail-closed holdout guard on receive/ingestion timestamps.
2. Preserve the exact raw frame in hourly JSONL.gz before any parsing.
3. Validate/normalize the message; control frames are ignored (raw kept).
4. Reject malformed/duplicate events into ``ingest_rejections`` (raw kept).
5. Emit validated canonical events to Parquet with explicit quality flags.

No missing exchange timestamp is ever fabricated, and no duplicate delivery is
silently discarded without a record.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

from .normalize import IgnoredMessage, ValidationError, detect_channel, normalize_message
from .schema import (
    FLAG_OUT_OF_ORDER,
    FLAG_SOURCE_TS_FUTURE,
    FLAG_SOURCE_TS_MISSING,
    FLAG_SOURCE_TS_STALE,
    CanonicalEvent,
    DuplicateDetector,
    OutOfOrderTracker,
    SchemaError,
    compute_event_id,
)
from .storage import ParquetEventStore, RawArchive, SQLiteStore
from .timeutil import parse_utc, now_utc

_DATA_SOURCES = frozenset({"binance", "coinbase", "polymarket", "chainlink"})


@dataclass(frozen=True)
class IngestOutcome:
    status: str  # accepted | duplicate | rejected | ignored
    events: tuple[CanonicalEvent, ...] = ()
    reason: str | None = None
    raw_path: str | None = None

    @property
    def event_ids(self) -> tuple[str, ...]:
        return tuple(event.event_id for event in self.events)


@dataclass
class IngestStats:
    accepted_events: int = 0
    duplicates: int = 0
    rejections: int = 0
    ignored: int = 0


class EventIngestor:
    def __init__(
        self,
        raw_archive: RawArchive,
        parquet_store: ParquetEventStore,
        sqlite_store: SQLiteStore,
        *,
        clock=now_utc,
        stale_after_ms: float = 5000.0,
        future_skew_ms: float = 1000.0,
        duplicate_detector: DuplicateDetector | None = None,
        order_tracker: OutOfOrderTracker | None = None,
    ):
        if not isinstance(stale_after_ms, (int, float)) or isinstance(stale_after_ms, bool) \
                or not math.isfinite(stale_after_ms) or stale_after_ms <= 0:
            raise ValueError("stale_after_ms must be a positive finite number")
        if not isinstance(future_skew_ms, (int, float)) or isinstance(future_skew_ms, bool) \
                or not math.isfinite(future_skew_ms) or future_skew_ms < 0:
            raise ValueError("future_skew_ms must be a non-negative finite number")
        self.raw_archive = raw_archive
        self.parquet_store = parquet_store
        self.sqlite_store = sqlite_store
        self.guard = raw_archive.guard
        self.clock = clock
        self.stale_after_ms = float(stale_after_ms)
        self.future_skew_ms = float(future_skew_ms)
        self.duplicates = duplicate_detector or DuplicateDetector()
        self.order_tracker = order_tracker or OutOfOrderTracker()
        self.stats = IngestStats()

    def _reject(self, source: str, channel: str | None, received: datetime,
                reason: str, raw_path: Path | None, raw_sha256: str | None) -> IngestOutcome:
        self.sqlite_store.record_rejection(
            source=source,
            channel=channel,
            received_timestamp=received,
            reason=reason,
            raw_path=str(raw_path) if raw_path is not None else None,
            raw_sha256=raw_sha256,
        )
        self.stats.rejections += 1
        return IngestOutcome(
            status="rejected", events=(), reason=reason,
            raw_path=str(raw_path) if raw_path is not None else None)

    def ingest(
        self,
        source: str,
        raw_message: Any,
        received_timestamp: Any,
        *,
        raw_channel: str | None = None,
        gap_flags: Iterable[str] = (),
        raw_text: str | None = None,
    ) -> IngestOutcome:
        if source not in _DATA_SOURCES:
            raise ValueError(f"unsupported ingest source {source!r}")
        received = parse_utc(received_timestamp, field="received_timestamp")
        # Fail closed before any archive directory/file exists.
        self.guard.require_allowed(received)
        ingestion = parse_utc(self.clock(), field="ingestion_timestamp")
        if ingestion < received:
            raise SchemaError("ingestion_timestamp must not precede received_timestamp")
        self.guard.require_allowed(ingestion)

        flags: list[str] = []
        for flag in gap_flags:
            if not isinstance(flag, str) or not flag:
                raise ValueError("gap_flags must contain non-empty strings")
            if flag not in flags:
                flags.append(flag)

        channel_for_raw = raw_channel
        if not channel_for_raw:
            if isinstance(raw_message, str):
                try:
                    probe = json.loads(raw_message)
                except json.JSONDecodeError:
                    probe = None
                channel_for_raw = (detect_channel(source, probe)
                                   if probe is not None else "unknown")
            else:
                channel_for_raw = detect_channel(source, raw_message)
        channel_for_raw = str(channel_for_raw)

        archive_payload: Any = raw_text if raw_text is not None else raw_message
        if isinstance(archive_payload, str):
            raw_text_on_disk = archive_payload
        elif isinstance(raw_text, str):
            raw_text_on_disk = raw_text
        else:
            try:
                raw_text_on_disk = RawArchive.text_of(archive_payload)
            except ValueError as exc:
                raise SchemaError(str(exc)) from exc
        raw_sha256 = hashlib.sha256(raw_text_on_disk.encode("utf-8")).hexdigest()

        # RAW FIRST: preserve frame before JSON parsing or validation.
        raw_path = self.raw_archive.write(
            source, channel_for_raw, raw_text_on_disk, received, ingestion,
            gap_flags=flags)

        parsed: Any
        if isinstance(raw_message, str):
            try:
                parsed = json.loads(raw_message)
            except json.JSONDecodeError as exc:
                return self._reject(
                    source, channel_for_raw, received,
                    f"json_decode: {exc}", raw_path, raw_sha256)
        else:
            parsed = raw_message

        try:
            normalized = normalize_message(source, parsed)
        except IgnoredMessage:
            self.stats.ignored += 1
            return IngestOutcome(status="ignored", events=(),
                                 reason="control_frame", raw_path=str(raw_path))
        except ValidationError as exc:
            return self._reject(
                source, channel_for_raw, received, f"validation: {exc}",
                raw_path, raw_sha256)
        except (TypeError, ValueError, KeyError) as exc:
            return self._reject(
                source, channel_for_raw, received,
                f"validation: {type(exc).__name__}: {exc}", raw_path, raw_sha256)

        accepted: list[CanonicalEvent] = []
        duplicate_in_call = 0
        sealed_in_call = 0
        for norm in normalized:
            event_flags = list(flags)
            source_ts = norm.source_timestamp
            if source_ts is not None:
                try:
                    self.guard.require_allowed(source_ts)
                except PermissionError:
                    # Do not emit canonical events whose venue date is sealed.
                    # Raw preservation already happened under the allowed
                    # receive date; record and exclude from canonical data.
                    self._reject(
                        source, norm.channel, received,
                        "sealed_holdout_source_timestamp", raw_path,
                        raw_sha256)
                    sealed_in_call += 1
                    continue
            for flag in norm.quality_flags:
                if flag not in event_flags:
                    event_flags.append(flag)

            if source_ts is None:
                if FLAG_SOURCE_TS_MISSING not in event_flags:
                    event_flags.append(FLAG_SOURCE_TS_MISSING)
            else:
                delta_ms = (received - source_ts).total_seconds() * 1000.0
                if delta_ms < -self.future_skew_ms:
                    if FLAG_SOURCE_TS_FUTURE not in event_flags:
                        event_flags.append(FLAG_SOURCE_TS_FUTURE)
                if delta_ms > self.stale_after_ms:
                    if FLAG_SOURCE_TS_STALE not in event_flags:
                        event_flags.append(FLAG_SOURCE_TS_STALE)
                if self.order_tracker.observe(source, norm.channel, source_ts):
                    if FLAG_OUT_OF_ORDER not in event_flags:
                        event_flags.append(FLAG_OUT_OF_ORDER)

            event_id = compute_event_id(
                norm.source, norm.channel, source_ts, norm.payload,
                market_id=norm.market_id, dedupe_key=norm.dedupe_key)
            if not self.duplicates.is_new(event_id):
                self._reject(
                    source, norm.channel, received, "duplicate", raw_path,
                    raw_sha256)
                duplicate_in_call += 1
                continue

            quality_flags = tuple(dict.fromkeys(event_flags))
            status = "degraded" if quality_flags else "ok"
            event = CanonicalEvent(
                event_id=event_id,
                source=norm.source,
                channel=norm.channel,
                market_id=norm.market_id,
                source_timestamp=source_ts,
                received_timestamp=received,
                ingestion_timestamp=ingestion,
                payload=norm.payload,
                data_quality_status=status,
                quality_flags=quality_flags,
            )
            self.parquet_store.add(event)
            accepted.append(event)

        if accepted:
            self.stats.accepted_events += len(accepted)
            return IngestOutcome(status="accepted", events=tuple(accepted),
                                 raw_path=str(raw_path))
        if duplicate_in_call:
            self.stats.duplicates += duplicate_in_call
            return IngestOutcome(status="duplicate", events=(),
                                 reason="duplicate", raw_path=str(raw_path))
        if sealed_in_call:
            return IngestOutcome(status="rejected", events=(),
                                 reason="sealed_holdout_source_timestamp",
                                 raw_path=str(raw_path))
        return self._reject(
            source, channel_for_raw, received,
            "validation: no_normalized_events", raw_path, raw_sha256)
