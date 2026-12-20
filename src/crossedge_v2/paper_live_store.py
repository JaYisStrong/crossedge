"""Separate paper-live SQLite/Parquet/JSONL store.

The live recorder owns ``data/v2/crossedge_v2.sqlite``.  Paper-live writes to
its own database and Parquet root so it cannot contend with or disrupt PID
14662.  Every write is guarded by the sealed-holdout policy.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

import pyarrow as pa
import pyarrow.parquet as pq

from .holdout import HoldoutGuard
from .timeutil import format_utc, parse_utc

__all__ = ["StatusEvent", "PaperLiveStore"]

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS live_sessions (
    session_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    stopped_at TEXT,
    status TEXT NOT NULL,
    config_version TEXT,
    recorder_pid INTEGER,
    mode TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS window_sessions (
    window_id TEXT PRIMARY KEY,
    slug TEXT,
    condition_id TEXT,
    epoch INTEGER,
    window_start TEXT,
    close_timestamp TEXT,
    state TEXT,
    up_token_id TEXT,
    down_token_id TEXT,
    price_to_beat REAL,
    price_to_beat_source TEXT,
    final_price REAL,
    outcome TEXT,
    updated_at TEXT,
    transition_reason TEXT,
    latest_epoch TEXT,
    latest_seq INTEGER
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
    window_id TEXT,
    market_id TEXT,
    token_id TEXT,
    engine TEXT,
    role TEXT,
    side TEXT,
    limit_price REAL,
    quantity REAL,
    creation_timestamp TEXT,
    arrival_timestamp TEXT,
    queue_ahead_estimate REAL,
    fill_quantity REAL,
    remaining_quantity REAL,
    cancel_timestamp TEXT,
    cancel_reason TEXT,
    state TEXT,
    execution_assumptions_json TEXT,
    paper_only INTEGER NOT NULL DEFAULT 1 CHECK (paper_only = 1)
);
CREATE TABLE IF NOT EXISTS fills (
    fill_id TEXT PRIMARY KEY,
    order_id TEXT,
    window_id TEXT,
    engine TEXT,
    role TEXT,
    token_id TEXT,
    fill_timestamp TEXT,
    price REAL,
    quantity REAL,
    fee REAL,
    markouts_json TEXT,
    adverse_selection INTEGER,
    paper_only INTEGER NOT NULL DEFAULT 1 CHECK (paper_only = 1)
);
CREATE TABLE IF NOT EXISTS markouts (
    fill_id TEXT,
    horizon TEXT,
    markout REAL,
    recorded_at TEXT,
    PRIMARY KEY (fill_id, horizon)
);
CREATE TABLE IF NOT EXISTS outcomes (
    window_id TEXT PRIMARY KEY,
    outcome TEXT,
    final_price REAL,
    price_to_beat REAL,
    resolved_at TEXT,
    source TEXT
);
CREATE TABLE IF NOT EXISTS status_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT,
    timestamp TEXT NOT NULL,
    engine TEXT,
    decision TEXT,
    detail_json TEXT
);
CREATE TABLE IF NOT EXISTS feed_gaps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT,
    kind TEXT,
    detail TEXT,
    received_timestamp TEXT
);
"""


def _json_text(value: Any) -> str | None:
    if value is None:
        return None
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sql_time(value: Any) -> str:
    return format_utc(parse_utc(value))


@dataclass(frozen=True)
class StatusEvent:
    session_id: str
    timestamp: datetime
    engine: str
    decision: str
    detail: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.session_id, str) or not self.session_id.strip():
            raise ValueError("session_id must be nonempty")
        if not isinstance(self.timestamp, datetime):
            raise ValueError("timestamp must be a datetime")
        if self.timestamp.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")
        if self.engine not in ("A", "B", "SYSTEM"):
            raise ValueError("engine must be A, B, or SYSTEM")
        if not isinstance(self.decision, str) or not self.decision.strip():
            raise ValueError("decision must be nonempty")
        if not isinstance(self.detail, Mapping):
            raise ValueError("detail must be a mapping")

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "timestamp": format_utc(self.timestamp),
            "engine": self.engine,
            "decision": self.decision,
            "detail": dict(self.detail),
        }


class PaperLiveStore:
    """Paper-live persistence isolated from the recorder database."""

    def __init__(
        self,
        path: str | Path,
        guard: HoldoutGuard,
        *,
        parquet_root: str | Path,
        status_jsonl: str | Path,
        parquet_flush_rows: int = 100,
    ) -> None:
        if not isinstance(guard, HoldoutGuard):
            raise ValueError("guard must be HoldoutGuard")
        if isinstance(parquet_flush_rows, bool) or not isinstance(parquet_flush_rows, int) \
                or parquet_flush_rows < 1:
            raise ValueError("parquet_flush_rows must be a positive integer")
        self.path = Path(path).resolve()
        self.guard = guard
        self.parquet_root = Path(parquet_root).resolve()
        self.status_jsonl = Path(status_jsonl).resolve()
        self.parquet_flush_rows = parquet_flush_rows
        self._lock = threading.RLock()
        self._parquet_rows: dict[tuple[str, str], list[dict[str, Any]]] = {}
        # Fail closed before creating any database, Parquet, or JSONL path.
        self.guard.require_allowed(datetime.now(timezone.utc))
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.path), timeout=30.0,
                                    check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._conn.executescript(_SCHEMA_SQL)
        self._migrate_schema()
        self._conn.commit()

    def _migrate_schema(self) -> None:
        """Add diagnostic columns to pre-existing paper-live databases."""
        with self._lock:
            existing = {
                row[1] for row in self._conn.execute(
                    "PRAGMA table_info(window_sessions)")
            }
            for name, declaration in (
                ("transition_reason", "TEXT"),
                ("latest_epoch", "TEXT"),
                ("latest_seq", "INTEGER"),
            ):
                if name not in existing:
                    self._conn.execute(
                        f"ALTER TABLE window_sessions ADD COLUMN {name} {declaration}")

    # ------------------------------------------------------------------ writes
    def _write(self, sql: str, params: Iterable[Any] = ()) -> int:
        with self._lock:
            cursor = self._conn.execute(sql, tuple(params))
            self._conn.commit()
            return int(cursor.lastrowid or 0)

    def start_session(self, session_id: str, started_at: Any,
                      config_version: str, recorder_pid: int | None) -> None:
        self.guard.require_allowed(started_at)
        self._write(
            "INSERT OR REPLACE INTO live_sessions(session_id, started_at, status, "
            "config_version, recorder_pid, mode) VALUES (?, ?, ?, ?, ?, ?)",
            (session_id, _sql_time(started_at), "running", config_version,
             recorder_pid, "paper_live_observation"),
        )

    def stop_session(self, session_id: str, stopped_at: Any,
                     status: str = "stopped") -> None:
        self.guard.require_allowed(stopped_at)
        self._write(
            "UPDATE live_sessions SET stopped_at=?, status=? WHERE session_id=?",
            (_sql_time(stopped_at), status, session_id),
        )

    def record_window(self, record: Mapping[str, Any]) -> None:
        updated = record.get("updated_at")
        self.guard.require_allowed(updated)
        columns = (
            "window_id", "slug", "condition_id", "epoch", "window_start",
            "close_timestamp", "state", "up_token_id", "down_token_id",
            "price_to_beat", "price_to_beat_source", "final_price", "outcome",
            "updated_at", "transition_reason", "latest_epoch", "latest_seq",
        )
        values = [record.get(name) for name in columns]
        for name in ("window_start", "close_timestamp", "updated_at"):
            index = columns.index(name)
            if values[index] is not None:
                values[index] = _sql_time(values[index])
        placeholders = ", ".join("?" for _ in columns)
        self._write(
            f"INSERT OR REPLACE INTO window_sessions({', '.join(columns)}) "
            f"VALUES ({placeholders})", values,
        )

    def record_prediction(self, record: Mapping[str, Any]) -> None:
        self.guard.require_allowed(record.get("timestamp"))
        payload = dict(record)
        payload["created_at"] = format_utc(datetime.now(timezone.utc))
        for name in ("probability_json", "fair_value_json",
                     "rejection_reasons_json"):
            payload[name] = _json_text(payload.get(name))
        columns = (
            "prediction_id", "timestamp", "market_id", "engine",
            "model_version", "feature_snapshot_id", "probability_json",
            "fair_value_json", "theoretical_edge", "execution_adjusted_edge",
            "decision", "rejection_reasons_json", "config_version", "created_at",
        )
        values = [payload.get(name) for name in columns]
        values[columns.index("timestamp")] = _sql_time(payload["timestamp"])
        placeholders = ", ".join("?" for _ in columns)
        self._write(
            f"INSERT OR REPLACE INTO predictions({', '.join(columns)}) "
            f"VALUES ({placeholders})", values,
        )

    def record_order(self, order: Any) -> None:
        record = order.to_dict() if hasattr(order, "to_dict") else dict(order)
        self.guard.require_allowed(record.get("created_at"))
        self._write(
            "INSERT OR REPLACE INTO orders(order_id, window_id, market_id, "
            "token_id, engine, role, side, limit_price, quantity, "
            "creation_timestamp, arrival_timestamp, queue_ahead_estimate, "
            "fill_quantity, remaining_quantity, cancel_timestamp, cancel_reason, "
            "state, execution_assumptions_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, "
            "?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (record.get("order_id"), record.get("window_id"),
             record.get("market_id"), record.get("token_id"),
             record.get("engine"), record.get("role"), record.get("side"),
             record.get("limit_price"), record.get("quantity"),
             record.get("created_at"), record.get("arrival_at"),
             record.get("queue_ahead"), record.get("fill_quantity"),
             record.get("remaining_quantity"), record.get("cancel_time"),
             record.get("cancel_reason"), record.get("status"),
             _json_text(record.get("execution_assumptions"))),
        )

    def record_fill(self, fill: Any, *, window_id: str,
                    role: str) -> None:
        record = fill.to_dict() if hasattr(fill, "to_dict") else dict(fill)
        self.guard.require_allowed(record.get("timestamp"))
        self._write(
            "INSERT OR REPLACE INTO fills(fill_id, order_id, window_id, engine, "
            "role, token_id, fill_timestamp, price, quantity, fee, "
            "markouts_json, adverse_selection) VALUES (?, ?, ?, ?, ?, ?, ?, ?, "
            "?, ?, ?, ?)",
            (record.get("fill_id"), record.get("order_id"), window_id,
             record.get("engine"), role, record.get("token_id"),
             record.get("timestamp"), record.get("price"),
             record.get("shares"), record.get("fee_usd"),
             _json_text(record.get("markouts")),
             int(bool(record.get("adverse_selection")))),
        )

    def record_markout(self, fill_id: str, horizon: str, markout: float,
                       recorded_at: Any) -> None:
        self.guard.require_allowed(recorded_at)
        self._write(
            "INSERT OR REPLACE INTO markouts(fill_id, horizon, markout, "
            "recorded_at) VALUES (?, ?, ?, ?)",
            (fill_id, horizon, float(markout), _sql_time(recorded_at)),
        )

    def record_outcome(self, window_id: str, outcome: str,
                       final_price: float | None, price_to_beat: float | None,
                       resolved_at: Any, source: str) -> None:
        self.guard.require_allowed(resolved_at)
        self._write(
            "INSERT OR REPLACE INTO outcomes(window_id, outcome, final_price, "
            "price_to_beat, resolved_at, source) VALUES (?, ?, ?, ?, ?, ?)",
            (window_id, outcome, final_price, price_to_beat,
             _sql_time(resolved_at), source),
        )

    def record_gap(self, source: str, kind: str, detail: str,
                   received_timestamp: Any) -> None:
        self.guard.require_allowed(received_timestamp)
        self._write(
            "INSERT INTO feed_gaps(source, kind, detail, received_timestamp) "
            "VALUES (?, ?, ?, ?)",
            (source, kind, detail, _sql_time(received_timestamp)),
        )

    def record_status(self, event: StatusEvent) -> None:
        if not isinstance(event, StatusEvent):
            raise ValueError("event must be StatusEvent")
        self.guard.require_allowed(event.timestamp)
        self._write(
            "INSERT INTO status_events(session_id, timestamp, engine, decision, "
            "detail_json) VALUES (?, ?, ?, ?, ?)",
            (event.session_id, _sql_time(event.timestamp), event.engine,
             event.decision, _json_text(dict(event.detail))),
        )
        self.status_jsonl.parent.mkdir(parents=True, exist_ok=True)
        with self.status_jsonl.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event.to_dict(), sort_keys=True,
                                    separators=(",", ":")) + "\n")
        day = event.timestamp.astimezone(timezone.utc).date().isoformat()
        self._parquet_rows.setdefault((day, event.engine), []).append(
            event.to_dict())
        if sum(len(rows) for rows in self._parquet_rows.values()) \
                >= self.parquet_flush_rows:
            self.flush()

    # ------------------------------------------------------------------ flush
    def flush(self) -> list[Path]:
        written: list[Path] = []
        with self._lock:
            for (day, engine), rows in sorted(self._parquet_rows.items()):
                if not rows:
                    continue
                self.guard.require_allowed(day)
                directory = self.parquet_root / f"date={day}" / f"engine={engine}"
                directory.mkdir(parents=True, exist_ok=True)
                path = directory / f"status-{uuid.uuid4().hex[:12]}.parquet"
                table = pa.Table.from_pylist(rows)
                pq.write_table(table, path)
                written.append(path)
            self._parquet_rows.clear()
        return written

    def close(self) -> None:
        with self._lock:
            self.flush()
            self._conn.close()
