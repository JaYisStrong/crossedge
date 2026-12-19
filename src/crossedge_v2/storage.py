"""Durable paper-research storage: raw JSONL.gz, Parquet, and SQLite.

Storage is raw-first. Every public-feed delivery is preserved as received
before validation, while only validated canonical events reach Parquet. Sealed
holdout dates are refused before any directory or file is created.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq

from .config import StoragePaths, storage_paths  # re-exported for callers
from .holdout import HoldoutGuard
from .schema import CanonicalEvent, SchemaError
from .timeutil import format_utc, parse_utc

__all__ = [
    "StoragePaths",
    "storage_paths",
    "RawArchive",
    "ParquetEventStore",
    "SQLiteStore",
    "REQUIRED_SQLITE_TABLES",
]

_SAFE_NAME = re.compile(r"^[a-z0-9_]+$")


def _safe_part(value: str, field: str) -> str:
    if not isinstance(value, str) or not _SAFE_NAME.match(value):
        raise ValueError(f"{field} must match [a-z0-9_]+, got {value!r}")
    return value


def json_text(value: Any) -> str:
    """Compact deterministic JSON for raw/storage text."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False)


class RawArchive:
    """Append-only raw JSONL.gz archive partitioned by UTC date, source, hour."""

    def __init__(self, root: str | Path, guard: HoldoutGuard):
        self.root = Path(root).resolve()
        self.guard = guard
        self._handles: dict[Path, Any] = {}
        # Feed callbacks and periodic Gamma discovery run on different
        # threads/tasks and may append to the same hourly raw file.
        self._write_lock = threading.RLock()

    @staticmethod
    def text_of(raw: Any) -> str:
        if isinstance(raw, str):
            return raw
        if isinstance(raw, (bytes, bytearray)):
            try:
                return bytes(raw).decode("utf-8")
            except UnicodeDecodeError as exc:
                raise ValueError("raw bytes are not valid UTF-8") from exc
        try:
            return json_text(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"raw message is not JSON serializable: {exc}") from exc

    def path_for(self, source: str, received_timestamp: datetime) -> Path:
        source = _safe_part(source, "source")
        received = parse_utc(received_timestamp, field="received_timestamp")
        day = received.date().isoformat()
        hour = f"{received.hour:02d}"
        return (self.root / f"date={day}" / f"source={source}"
                / f"{source}_{day}T{hour}.jsonl.gz")

    def write(
        self,
        source: str,
        channel: str,
        raw: Any,
        received_timestamp: Any,
        ingestion_timestamp: Any,
        gap_flags: Iterable[str] = (),
    ) -> Path:
        source = _safe_part(source, "source")
        if not isinstance(channel, str) or not channel or "\n" in channel:
            raise ValueError("channel must be a non-empty single-line string")
        received = parse_utc(received_timestamp, field="received_timestamp")
        ingestion = parse_utc(ingestion_timestamp, field="ingestion_timestamp")
        if ingestion < received:
            raise ValueError("ingestion_timestamp must not precede received_timestamp")
        flags = list(gap_flags)
        if not all(isinstance(flag, str) and flag for flag in flags):
            raise ValueError("gap_flags must contain non-empty strings")
        # Fail closed before creating directories or touching any file.
        self.guard.require_allowed(received, ingestion)

        path = self.path_for(source, received)
        raw_text = self.text_of(raw)
        raw_sha256 = hashlib.sha256(raw_text.encode("utf-8")).hexdigest()
        record = {
            "raw_schema_version": 1,
            "source": source,
            "channel": channel,
            "received_timestamp": format_utc(received),
            "ingestion_timestamp": format_utc(ingestion),
            "gap_flags": flags,
            "raw_sha256": raw_sha256,
            "raw": raw_text,
        }
        line = json_text(record) + "\n"
        compressed = gzip.compress(line.encode("utf-8"), compresslevel=6, mtime=0)
        with self._write_lock:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("ab") as handle:
                handle.write(compressed)
        return path

    def close(self) -> None:
        # Writes are completed per delivery; there are no open handles.
        return None

    def __enter__(self) -> "RawArchive":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


class ParquetEventStore:
    """Buffered canonical event Parquet writer partitioned by receive date/source."""

    ARROW_SCHEMA = pa.schema([
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("source", pa.string(), nullable=False),
        pa.field("channel", pa.string(), nullable=False),
        pa.field("market_id", pa.string(), nullable=True),
        pa.field("source_timestamp", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("received_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingestion_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("payload", pa.string(), nullable=False),
        pa.field("data_quality_status", pa.string(), nullable=False),
        pa.field("quality_flags", pa.list_(pa.string()), nullable=False),
        pa.field("schema_version", pa.int64(), nullable=False),
    ])

    def __init__(self, root: str | Path, guard: HoldoutGuard,
                 batch_size: int = 5000):
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) \
                or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        self.root = Path(root).resolve()
        self.guard = guard
        self.batch_size = batch_size
        self._buffer: list[CanonicalEvent] = []
        # Feed ingestion runs on the event loop while periodic flushes may run
        # in a worker thread; serialize access to the buffer.
        self._lock = threading.RLock()

    def __len__(self) -> int:
        with self._lock:
            return len(self._buffer)

    def add(self, event: CanonicalEvent) -> None:
        if not isinstance(event, CanonicalEvent):
            raise SchemaError("ParquetEventStore only accepts CanonicalEvent")
        self.guard.require_allowed(event.received_timestamp,
                                   event.ingestion_timestamp)
        if event.source_timestamp is not None:
            self.guard.require_allowed(event.source_timestamp)
        with self._lock:
            self._buffer.append(event)
            if len(self._buffer) >= self.batch_size:
                self.flush()

    def flush(self) -> list[Path]:
        with self._lock:
            return self._flush_locked()

    def _flush_locked(self) -> list[Path]:
        if not self._buffer:
            return []
        # Snapshot the batch so a failed write can be restored while new
        # deliveries wait on the lock.
        events_snapshot = list(self._buffer)
        groups: dict[tuple[str, str], list[CanonicalEvent]] = {}
        for event in events_snapshot:
            day = event.received_timestamp.astimezone(timezone.utc).date().isoformat()
            groups.setdefault((day, event.source), []).append(event)
        written: list[Path] = []
        for (day, source), events in sorted(groups.items()):
            # Guard again immediately before creating/writing partition paths.
            self.guard.require_allowed(day)
            rows = [event.to_row() for event in events]
            try:
                table = pa.Table.from_pylist(rows, schema=self.ARROW_SCHEMA)
            except (pa.ArrowException, TypeError, ValueError) as exc:
                # Nothing in the snapshot has been removed yet; keep all of it
                # for a later retry.
                raise SchemaError(
                    f"failed to build canonical Parquet table: {exc}") from exc
            directory = self.root / f"date={day}" / f"source={source}"
            directory.mkdir(parents=True, exist_ok=True)
            stem = f"part-{time.time_ns()}-{uuid.uuid4().hex[:8]}"
            final_path = directory / f"{stem}.parquet"
            tmp_path = directory / f".{stem}.parquet.tmp"
            try:
                pq.write_table(table, tmp_path, compression="zstd")
                os.replace(tmp_path, final_path)
            except Exception:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass
                # Preserve unflushed events on partial failure.
                self._buffer = events_snapshot
                raise
            written.append(final_path)
        # The lock was held for the whole snapshot, so no new deliveries were
        # added concurrently; all events in the snapshot are on disk now.
        self._buffer.clear()
        return written

    def _iter_partition_dirs(self, date: str | None,
                             source: str | None) -> Iterable[tuple[str, str, Path]]:
        if date is not None:
            day = str(date)
            self.guard.require_allowed(day)
            date_dirs = [self.root / f"date={day}"]
        else:
            date_dirs = sorted(self.root.glob("date=*")) if self.root.exists() else []
            for date_dir in date_dirs:
                day = date_dir.name.split("=", 1)[-1]
                # Fail closed: never read into a sealed holdout partition.
                self.guard.require_allowed(day)
        for date_dir in date_dirs:
            if not date_dir.exists():
                continue
            day = date_dir.name.split("=", 1)[-1]
            if source is not None:
                source = _safe_part(source, "source")
                source_dirs = [date_dir / f"source={source}"]
            else:
                source_dirs = sorted(date_dir.glob("source=*"))
            for source_dir in source_dirs:
                if not source_dir.exists():
                    continue
                src = source_dir.name.split("=", 1)[-1]
                yield day, src, source_dir

    def read_rows(self, *, date: str | None = None,
                  source: str | None = None) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for _, _, source_dir in self._iter_partition_dirs(date, source):
            for path in sorted(source_dir.glob("part-*.parquet")):
                # Do not let Arrow infer Hive partition columns from
                # date=/source= directory names; the canonical file already
                # carries typed `source` and timestamp columns.
                table = pq.ParquetFile(path).read()
                for row in table.to_pylist():
                    payload_text = row.get("payload")
                    try:
                        row["payload"] = json.loads(payload_text)
                    except (TypeError, json.JSONDecodeError) as exc:
                        raise SchemaError(
                            f"corrupt payload JSON in {path}: {exc}") from exc
                    rows.append(row)
        rows.sort(key=lambda r: (
            r["received_timestamp"], r["ingestion_timestamp"],
            r["source"], r["channel"], r["event_id"]))
        return rows

    def date_partitions(self) -> list[str]:
        if not self.root.exists():
            return []
        days = sorted(p.name.split("=", 1)[-1] for p in self.root.glob("date=*"))
        for day in days:
            self.guard.require_allowed(day)
        return days


REQUIRED_SQLITE_TABLES = frozenset({
    "markets", "predictions", "orders", "fills", "positions",
    "settlements", "experiments", "model_versions", "risk_events",
    "decision_logs", "clock_offsets", "feed_gaps", "ingest_rejections",
    "recorder_runs", "recorder_heartbeats",
})

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS markets (
    condition_id TEXT PRIMARY KEY,
    slug TEXT UNIQUE,
    yes_token_id TEXT,
    no_token_id TEXT,
    start_timestamp TEXT,
    settlement_deadline TEXT,
    settlement_source TEXT,
    rule_text TEXT,
    rule_text_sha256 TEXT,
    settlement_model TEXT,
    twap_lookback_seconds INTEGER,
    equality_resolves_up INTEGER DEFAULT 0,
    provisional_start_ref INTEGER DEFAULT 0,
    rule_verified INTEGER DEFAULT 0,
    token_mapping_verified INTEGER DEFAULT 0,
    fees_enabled INTEGER,
    fee_taker_rate REAL,
    fee_maker_rate REAL,
    fee_exponent REAL,
    fee_taker_only INTEGER,
    tick_size REAL,
    min_order_size REAL,
    metadata_status TEXT,
    raw_json TEXT,
    first_seen_timestamp TEXT,
    last_updated_timestamp TEXT
);
CREATE TABLE IF NOT EXISTS predictions (
    prediction_id TEXT PRIMARY KEY,
    timestamp TEXT NOT NULL,
    market_id TEXT,
    engine TEXT,
    model_version TEXT,
    feature_snapshot_id TEXT,
    probability_json TEXT,
    fair_value_json TEXT,
    theoretical_edge REAL,
    execution_adjusted_edge REAL,
    decision TEXT,
    rejection_reasons_json TEXT,
    config_version TEXT,
    created_at TEXT
);
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    market_id TEXT,
    token_id TEXT,
    engine TEXT,
    side TEXT,
    limit_price REAL,
    quantity REAL,
    creation_timestamp TEXT,
    arrival_timestamp TEXT,
    queue_ahead_estimate REAL,
    fill_quantity REAL DEFAULT 0,
    remaining_quantity REAL,
    cancel_timestamp TEXT,
    cancel_reason TEXT,
    repricing_history_json TEXT,
    state TEXT,
    execution_assumptions_json TEXT,
    engine_version TEXT,
    paper_only INTEGER NOT NULL DEFAULT 1 CHECK (paper_only = 1)
);
CREATE TABLE IF NOT EXISTS fills (
    fill_id TEXT PRIMARY KEY,
    order_id TEXT REFERENCES orders(order_id),
    fill_timestamp TEXT,
    price REAL,
    quantity REAL,
    fee REAL,
    slippage REAL,
    adverse_selection_json TEXT,
    fill_model TEXT,
    queue_position_uncertain INTEGER DEFAULT 1,
    paper_only INTEGER NOT NULL DEFAULT 1 CHECK (paper_only = 1)
);
CREATE TABLE IF NOT EXISTS positions (
    position_id TEXT PRIMARY KEY,
    engine TEXT,
    market_id TEXT,
    token_id TEXT,
    quantity REAL,
    average_cost REAL,
    realized_pnl REAL,
    updated_timestamp TEXT,
    paper_only INTEGER NOT NULL DEFAULT 1 CHECK (paper_only = 1)
);
CREATE TABLE IF NOT EXISTS settlements (
    settlement_id TEXT PRIMARY KEY,
    market_id TEXT,
    settlement_timestamp TEXT,
    settlement_model TEXT,
    reference_source TEXT,
    strike REAL,
    reference_value REAL,
    outcome TEXT,
    verified INTEGER DEFAULT 0,
    data_quality_status TEXT,
    raw_observations_json TEXT,
    created_at TEXT
);
CREATE TABLE IF NOT EXISTS experiments (
    experiment_id TEXT PRIMARY KEY,
    dataset_version TEXT,
    model_config_json TEXT,
    feature_version TEXT,
    train_start TEXT,
    train_end TEXT,
    validation_start TEXT,
    validation_end TEXT,
    test_start TEXT,
    test_end TEXT,
    execution_assumptions_json TEXT,
    results_json TEXT,
    software_version TEXT,
    random_seed INTEGER,
    created_at TEXT,
    recorded_before_test INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS model_versions (
    model_version TEXT PRIMARY KEY,
    engine TEXT,
    description TEXT,
    config_json TEXT,
    code_version TEXT,
    created_at TEXT,
    verified INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS risk_events (
    risk_event_id TEXT PRIMARY KEY,
    timestamp TEXT,
    engine TEXT,
    rule TEXT,
    severity TEXT,
    detail TEXT,
    decision TEXT,
    created_at TEXT
);
CREATE TABLE IF NOT EXISTS decision_logs (
    decision_id TEXT PRIMARY KEY,
    timestamp TEXT,
    market_id TEXT,
    engine TEXT,
    model_version TEXT,
    feature_snapshot_id TEXT,
    decision TEXT,
    probability_json TEXT,
    fair_value_json TEXT,
    edge_json TEXT,
    rejection_reasons_json TEXT,
    config_version TEXT,
    logged_at TEXT
);
CREATE TABLE IF NOT EXISTS clock_offsets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    checked_at TEXT NOT NULL,
    server TEXT,
    offset_ms REAL,
    round_trip_ms REAL,
    threshold_ms REAL,
    exceeds_threshold INTEGER DEFAULT 0,
    reachable INTEGER DEFAULT 0,
    error TEXT,
    raw_json TEXT
);
CREATE TABLE IF NOT EXISTS feed_gaps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    kind TEXT NOT NULL,
    detail TEXT,
    received_timestamp TEXT NOT NULL,
    metadata_json TEXT
);
CREATE TABLE IF NOT EXISTS ingest_rejections (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    received_timestamp TEXT NOT NULL,
    source TEXT,
    channel TEXT,
    reason TEXT NOT NULL,
    raw_path TEXT,
    raw_sha256 TEXT
);
CREATE TABLE IF NOT EXISTS recorder_runs (
    run_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    stopped_at TEXT,
    status TEXT NOT NULL,
    config_version TEXT,
    sources_json TEXT,
    frames_counts_json TEXT,
    gaps_count INTEGER DEFAULT 0,
    error TEXT
);
CREATE TABLE IF NOT EXISTS recorder_heartbeats (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    sources_json TEXT,
    status TEXT
);
CREATE INDEX IF NOT EXISTS idx_clock_offsets_checked_at ON clock_offsets(checked_at);
CREATE INDEX IF NOT EXISTS idx_feed_gaps_received ON feed_gaps(received_timestamp);
CREATE INDEX IF NOT EXISTS idx_rejections_received ON ingest_rejections(received_timestamp);
CREATE INDEX IF NOT EXISTS idx_heartbeats_at ON recorder_heartbeats(heartbeat_at);
"""


def _sql_time(value: Any) -> str:
    return format_utc(parse_utc(value))


class SQLiteStore:
    """SQLite state store (WAL) for metadata, logs, and future paper results."""

    def __init__(self, path: str | Path, guard: HoldoutGuard,
                 *, initialize: bool = False):
        self.path = Path(path).resolve()
        self.guard = guard
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None
        if initialize:
            self.initialize()

    def initialize(self) -> "SQLiteStore":
        with self._lock:
            if self._conn is not None:
                return self
            self.path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(self.path), timeout=30.0,
                                   check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA busy_timeout=30000")
            conn.executescript(_SCHEMA_SQL)
            conn.commit()
            self._conn = conn
            missing = REQUIRED_SQLITE_TABLES - set(self.table_names())
            if missing:
                raise RuntimeError(f"SQLite schema missing tables: {sorted(missing)}")
            return self

    def _connection(self) -> sqlite3.Connection:
        if self._conn is None:
            self.initialize()
        assert self._conn is not None
        return self._conn

    def table_names(self) -> list[str]:
        rows = self.query("SELECT name FROM sqlite_master WHERE type='table'")
        return [row[0] for row in rows]

    def query(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        with self._lock:
            cur = self._connection().execute(sql, tuple(params))
            return list(cur.fetchall())

    def _write(self, sql: str, params: Iterable[Any] = ()) -> int:
        with self._lock:
            conn = self._connection()
            cur = conn.execute(sql, tuple(params))
            conn.commit()
            return int(cur.lastrowid or 0)

    def record_clock_offset(
        self,
        *,
        checked_at: Any,
        server: str | None,
        offset_ms: float | None,
        round_trip_ms: float | None,
        threshold_ms: float,
        exceeds_threshold: bool,
        reachable: bool,
        error: str | None = None,
        raw_json: Any = None,
    ) -> int:
        if isinstance(raw_json, (dict, list)):
            raw_json = json_text(raw_json)
        return self._write(
            "INSERT INTO clock_offsets(checked_at, server, offset_ms, "
            "round_trip_ms, threshold_ms, exceeds_threshold, reachable, error, "
            "raw_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (_sql_time(checked_at), server, offset_ms, round_trip_ms,
             float(threshold_ms), int(bool(exceeds_threshold)),
             int(bool(reachable)), error, raw_json),
        )

    def record_gap(self, source: str, kind: str, detail: str | None,
                   received_timestamp: Any,
                   metadata: Any = None) -> int:
        if isinstance(metadata, (dict, list)):
            metadata = json_text(metadata)
        return self._write(
            "INSERT INTO feed_gaps(source, kind, detail, received_timestamp, "
            "metadata_json) VALUES (?, ?, ?, ?, ?)",
            (source, kind, detail, _sql_time(received_timestamp), metadata),
        )

    def record_rejection(self, source: str, channel: str | None,
                         received_timestamp: Any, reason: str,
                         raw_path: str | None = None,
                         raw_sha256: str | None = None) -> int:
        return self._write(
            "INSERT INTO ingest_rejections(received_timestamp, source, channel, "
            "reason, raw_path, raw_sha256) VALUES (?, ?, ?, ?, ?, ?)",
            (_sql_time(received_timestamp), source, channel, reason,
             raw_path, raw_sha256),
        )

    def start_run(self, run_id: str, started_at: Any, config_version: str,
                  sources: Iterable[str]) -> None:
        self._write(
            "INSERT INTO recorder_runs(run_id, started_at, status, "
            "config_version, sources_json, frames_counts_json, gaps_count) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (run_id, _sql_time(started_at), "running", config_version,
             json_text(list(sources)), json_text({}), 0),
        )

    def finish_run(self, run_id: str, stopped_at: Any, status: str,
                   frames_counts: dict[str, Any] | None = None,
                   gaps_count: int = 0, error: str | None = None) -> None:
        self._write(
            "UPDATE recorder_runs SET stopped_at=?, status=?, "
            "frames_counts_json=?, gaps_count=?, error=? WHERE run_id=?",
            (_sql_time(stopped_at), status,
             json_text(frames_counts or {}), int(gaps_count), error, run_id),
        )

    def heartbeat(self, run_id: str, heartbeat_at: Any,
                  sources: Iterable[str], status: str = "running") -> int:
        return self._write(
            "INSERT INTO recorder_heartbeats(run_id, heartbeat_at, "
            "sources_json, status) VALUES (?, ?, ?, ?)",
            (run_id, _sql_time(heartbeat_at), json_text(list(sources)), status),
        )

    def upsert_market(self, record: dict[str, Any]) -> None:
        """Insert/update discovered Gamma market metadata (raw JSON retained)."""
        allowed = [
            "condition_id", "slug", "yes_token_id", "no_token_id",
            "start_timestamp", "settlement_deadline", "settlement_source",
            "rule_text", "rule_text_sha256", "settlement_model",
            "twap_lookback_seconds", "equality_resolves_up",
            "provisional_start_ref", "rule_verified", "token_mapping_verified",
            "fees_enabled", "fee_taker_rate", "fee_maker_rate", "fee_exponent",
            "fee_taker_only", "tick_size", "min_order_size", "metadata_status",
            "raw_json", "first_seen_timestamp", "last_updated_timestamp",
        ]
        if "condition_id" not in record or not record["condition_id"]:
            raise ValueError("market record requires condition_id")
        clean: dict[str, Any] = {}
        for key in allowed:
            if key in record:
                value = record[key]
                if key == "raw_json" and isinstance(value, (dict, list)):
                    value = json_text(value)
                elif key in ("start_timestamp", "settlement_deadline",
                             "first_seen_timestamp", "last_updated_timestamp") \
                        and value is not None:
                    value = _sql_time(value)
                elif key in ("equality_resolves_up", "provisional_start_ref",
                             "rule_verified", "token_mapping_verified",
                             "fees_enabled", "fee_taker_only") \
                        and value is not None:
                    value = int(bool(value))
                clean[key] = value
        cols = list(clean.keys())
        placeholders = ", ".join("?" for _ in cols)
        # Preserve the original first-seen timestamp when discovery refreshes
        # an existing market; update-last-seen and metadata still change.
        updates = ", ".join(f"{c}=excluded.{c}" for c in cols
                            if c not in ("condition_id", "first_seen_timestamp"))
        self._write(
            f"INSERT INTO markets({', '.join(cols)}) VALUES ({placeholders}) "
            f"ON CONFLICT(condition_id) DO UPDATE SET {updates}",
            [clean[c] for c in cols],
        )

    def record_settlement(self, record: dict[str, Any]) -> None:
        """Persist one shared settlement-engine result (paper ledger)."""
        required = ("settlement_id", "market_id", "settlement_timestamp",
                    "settlement_model", "reference_source", "outcome",
                    "verified", "data_quality_status")
        if any(key not in record or record[key] is None for key in required):
            raise ValueError("settlement record missing required fields")
        columns = [
            "settlement_id", "market_id", "settlement_timestamp",
            "settlement_model", "reference_source", "strike",
            "reference_value", "outcome", "verified", "data_quality_status",
            "raw_observations_json", "created_at",
        ]
        values = [record.get(name) for name in columns]
        values[columns.index("settlement_timestamp")] = _sql_time(
            record["settlement_timestamp"]
        )
        values[columns.index("verified")] = int(bool(record["verified"]))
        raw = record.get("raw_observations_json")
        if isinstance(raw, (dict, list)):
            raw = json_text(raw)
        values[columns.index("raw_observations_json")] = raw
        created = record.get("created_at")
        values[columns.index("created_at")] = (
            _sql_time(created) if created is not None else None
        )
        placeholders = ", ".join("?" for _ in columns)
        self._write(
            f"INSERT OR REPLACE INTO settlements({', '.join(columns)}) "
            f"VALUES ({placeholders})",
            values,
        )

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
