"""Raw JSONL.gz and ZSTD-compressed Parquet storage for Phase 0.

Every row carries both ``source_ts`` (venue timestamp, if present) and
``received_ts`` (local UTC receipt time). No feature may use ``source_ts`` to
look ahead; analysis must filter on ``received_ts``.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

RAW_ROOT = Path("data/raw")
PARSED_ROOT = Path("data/parsed")

COMMON = [
    ("source_ts", pa.string()),
    ("received_ts", pa.string()),
    ("gap_flags", pa.string()),
]

SCHEMAS: dict[str, pa.Schema] = {
    "ticks": pa.schema(COMMON + [
        ("venue", pa.string()), ("symbol", pa.string()),
        ("bid", pa.float64()), ("ask", pa.float64()),
        ("bid_size", pa.float64()), ("ask_size", pa.float64()),
    ]),
    "trades": pa.schema(COMMON + [
        ("venue", pa.string()), ("asset_id", pa.string()),
        ("price", pa.float64()), ("size", pa.float64()),
        ("side_field", pa.string()),
    ]),
    "book_updates": pa.schema(COMMON + [
        ("venue", pa.string()), ("asset_id", pa.string()),
        ("event_type", pa.string()), ("top_bids_json", pa.string()),
        ("top_asks_json", pa.string()), ("best_bid", pa.float64()),
        ("best_ask", pa.float64()),
    ]),
    "markets": pa.schema(COMMON + [
        ("slug", pa.string()), ("condition_id", pa.string()),
        ("yes_token_id", pa.string()), ("no_token_id", pa.string()),
        ("settlement_source", pa.string()),
        ("settlement_timestamp", pa.string()),
        ("equality_is_up", pa.bool_()),
        ("fee_rate", pa.float64()), ("tick_size", pa.float64()),
        ("min_order_size", pa.float64()),
        ("simulation_eligible", pa.bool_()),
        ("exclude_reasons", pa.string()),
    ]),
    "feasibility": pa.schema(COMMON + [
        ("slug", pa.string()), ("condition_id", pa.string()),
        ("capital", pa.float64()), ("max_per_order_usdc", pa.float64()),
        ("price", pa.float64()), ("min_order_size_shares", pa.float64()),
        ("minimum_order_cost_usdc", pa.float64()), ("feasible", pa.bool_()),
        ("recording_blocked", pa.bool_()),
    ]),
    "price_feed": pa.schema(COMMON + [
        ("topic", pa.string()), ("asset", pa.string()),
        ("value", pa.float64()), ("raw_value", pa.string()),
    ]),
    "gaps": pa.schema(COMMON + [
        ("source", pa.string()), ("detail", pa.string()),
    ]),
}


def utc_iso(ts: float | None = None) -> str:
    from datetime import datetime, timezone
    dt = datetime.fromtimestamp(ts, tz=timezone.utc) if ts is not None else datetime.now(timezone.utc)
    return dt.isoformat(timespec="milliseconds")


class RawWriter:
    """Append raw messages to one gzip JSONL file per source per UTC hour."""

    def __init__(self, root: Path = RAW_ROOT):
        self.root = Path(root)
        self._handles: dict[Path, Any] = {}

    def write(self, source: str, channel: str, payload: Any,
              source_ts: str | None, received_ts: str,
              gap_flags: list[str] | None = None) -> Path:
        from datetime import datetime
        hour = datetime.fromisoformat(received_ts.replace("Z", "+00:00")).strftime("%Y-%m-%dT%H")
        path = self.root / hour[:10] / f"{source}_{hour}.jsonl.gz"
        path.parent.mkdir(parents=True, exist_ok=True)
        if path not in self._handles:
            self._handles[path] = gzip.open(path, "at", encoding="utf-8")
        record = {
            "source": source, "channel": channel, "source_ts": source_ts,
            "received_ts": received_ts, "gap_flags": gap_flags or [], "payload": payload,
        }
        self._handles[path].write(json.dumps(record, separators=(",", ":")) + "\n")
        self._handles[path].flush()
        return path

    def close(self) -> None:
        for handle in self._handles.values():
            handle.close()
        self._handles.clear()


class ParquetWriter:
    """Buffer parsed rows and write ZSTD Parquet partitioned by UTC date."""

    def __init__(self, root: Path = PARSED_ROOT):
        self.root = Path(root)
        self._rows: dict[str, list[dict[str, Any]]] = {k: [] for k in SCHEMAS}

    def add(self, table: str, row: dict[str, Any]) -> None:
        if table not in SCHEMAS:
            raise KeyError(f"unknown parsed table: {table}")
        self._rows[table].append(row)

    def rows(self, table: str) -> list[dict[str, Any]]:
        return list(self._rows[table])

    def flush(self) -> dict[str, Path]:
        written: dict[str, Path] = {}
        for table, rows in self._rows.items():
            if not rows:
                continue
            dates = {str(r["received_ts"])[:10] for r in rows}
            by_date: dict[str, list[dict[str, Any]]] = {d: [] for d in dates}
            for row in rows:
                by_date[str(row["received_ts"])[:10]].append(row)
            for date, day_rows in by_date.items():
                path = self.root / date / f"{table}.parquet"
                path.parent.mkdir(parents=True, exist_ok=True)
                arrays = {
                    name: [r.get(name) for r in day_rows]
                    for name in SCHEMAS[table].names
                }
                new = pa.table(arrays, schema=SCHEMAS[table])
                if path.exists():
                    old = pq.read_table(path)
                    new = pa.concat_tables([old, new])
                pq.write_table(new, path, compression="zstd")
                written[table] = path
            self._rows[table] = []
        return written
