"""Convert downloaded raw archives to compact ZSTD Parquet, then delete raw.

Rows are streamed in fixed-size batches: a day contains tens of millions of
book updates, so buffering a whole day in memory is not safe. Historical
receive timestamps come from the third-party collector for the Polymarket
files. The Binance daily archive has no receive time, so it is flagged
``archival_receive_ts_unknown`` instead of silently assuming one.
"""

from __future__ import annotations

import csv
import json
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ingest.book_replay import iter_frames
from recorder.book import BookState
from recorder.storage import SCHEMAS, utc_iso

BATCH_ROWS = 50_000


class TableWriter:
    """Write fixed-size row groups to one ZSTD Parquet file."""

    def __init__(self, path: Path, schema: pa.Schema, batch: int = BATCH_ROWS):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.schema = schema
        self.batch = batch
        self.count = 0
        self._buffer: list[dict[str, Any]] = []
        self._writer = pq.ParquetWriter(path, schema, compression="zstd")

    def add(self, row: dict[str, Any]) -> None:
        self._buffer.append(row)
        if len(self._buffer) >= self.batch:
            self.flush()

    def flush(self) -> None:
        if not self._buffer:
            return
        cols = {name: [r.get(name) for r in self._buffer]
                for name in self.schema.names}
        self._writer.write_table(pa.table(cols, schema=self.schema))
        self.count += len(self._buffer)
        self._buffer.clear()

    def close(self) -> dict[str, Any]:
        self.flush()
        self._writer.close()
        metadata = pq.ParquetFile(self.path).metadata
        if metadata.num_rows != self.count:
            raise IOError(f"parquet verification failed for {self.path}: "
                          f"{metadata.num_rows} != {self.count}")
        return {"path": str(self.path), "rows": self.count,
                "row_groups": metadata.num_row_groups}


def _iso_us(value: Any) -> str | None:
    """Binance aggTrades timestamps are integer microseconds since epoch."""
    if value in (None, "", 0):
        return None
    try:
        return datetime.fromtimestamp(int(value) / 1_000_000, tz=timezone.utc).isoformat(
            timespec="microseconds")
    except (TypeError, ValueError):
        return None


def _iso_ms(value: Any) -> str | None:
    if value in (None, "", 0):
        return None
    try:
        return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc).isoformat(
            timespec="milliseconds")
    except (TypeError, ValueError):
        return None


def convert_day(date: str, raw_root: Path, parsed_root: Path,
                delete_raw: bool = True, batch: int = BATCH_ROWS) -> dict[str, Any]:
    raw_dir = raw_root / date
    out_dir = parsed_root / date
    clob = raw_dir / "BTC_clob.jsonl.gz"
    rtds = raw_dir / "BTC_rtds.jsonl.gz"
    if not clob.exists() or not rtds.exists():
        raise FileNotFoundError(f"missing raw files for {date} in {raw_dir}")

    writers = {
        name: TableWriter(out_dir / f"{name}.parquet", SCHEMAS[schema], batch)
        for name, schema in (("book_updates", "book_updates"),
                             ("trades", "trades"),
                             ("price_feed", "price_feed"),
                             ("binance_trades", "trades"))
    }
    books: dict[str, BookState] = {}

    try:
        def add_snapshot(snap: dict[str, Any], recv: str) -> None:
            asset = str(snap.get("asset_id", ""))
            book = books.setdefault(asset, BookState())
            book.apply_snapshot(snap)
            top = book.top_levels(5)
            writers["book_updates"].add({
                "source_ts": _iso_ms(snap.get("timestamp")), "received_ts": recv,
                "gap_flags": "", "venue": "clob", "asset_id": asset,
                "event_type": "book_snapshot",
                "top_bids_json": json.dumps(top["bids"]),
                "top_asks_json": json.dumps(top["asks"]),
                "best_bid": book.best_bid, "best_ask": book.best_ask,
            })

        for event, received, _meta in iter_frames(clob):
            recv = received or utc_iso()
            if isinstance(event, list):
                for snap in event:
                    if isinstance(snap, dict) and "bids" in snap:
                        add_snapshot(snap, recv)
            elif isinstance(event, dict) and "bids" in event:
                add_snapshot(event, recv)
            elif isinstance(event, dict) and "price_changes" in event:
                by_asset: dict[str, list[dict[str, Any]]] = {}
                for change in event["price_changes"]:
                    by_asset.setdefault(str(change["asset_id"]), []).append(change)
                for asset, changes in by_asset.items():
                    book = books.setdefault(asset, BookState())
                    book.apply_changes(changes)
                    top = book.top_levels(5)
                    writers["book_updates"].add({
                        "source_ts": _iso_ms(event.get("timestamp")),
                        "received_ts": recv, "gap_flags": "", "venue": "clob",
                        "asset_id": asset, "event_type": "price_changes",
                        "top_bids_json": json.dumps(top["bids"]),
                        "top_asks_json": json.dumps(top["asks"]),
                        "best_bid": book.best_bid, "best_ask": book.best_ask,
                    })
            elif isinstance(event, dict) and "price" in event and "asset_id" in event:
                writers["trades"].add({
                    "source_ts": _iso_ms(event.get("timestamp")),
                    "received_ts": recv, "gap_flags": "", "venue": "clob",
                    "asset_id": str(event["asset_id"]),
                    "price": float(event["price"]),
                    "size": float(event.get("size") or 0),
                    "side_field": str(event.get("side", "")),
                })

        for event, received, _meta in iter_frames(rtds):
            if not isinstance(event, dict):
                continue
            payload = event.get("payload") if isinstance(event.get("payload"), dict) else event
            value = payload.get("value", payload.get("price"))
            writers["price_feed"].add({
                "source_ts": _iso_ms(event.get("timestamp") or payload.get("timestamp")),
                "received_ts": received or utc_iso(), "gap_flags": "",
                "topic": str(event.get("topic", "")),
                "asset": str(payload.get("symbol", "")),
                "value": float(value) if value is not None else None,
                "raw_value": str(payload.get("full_accuracy_value", value)),
            })

        bin_zip = raw_dir / f"BTCUSDT-aggTrades-{date}.zip"
        if not bin_zip.exists():
            raise FileNotFoundError(f"missing Binance archive: {bin_zip}")
        with zipfile.ZipFile(bin_zip) as zf:
            names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
            if len(names) != 1:
                raise ValueError(f"expected one CSV in {bin_zip}, got {names}")
            # Binance daily aggTrades CSVs are headerless, in this fixed order.
            columns = ("agg_trade_id", "price", "quantity", "first_trade_id",
                       "last_trade_id", "timestamp_us", "is_buyer_maker",
                       "is_best_match")
            with zf.open(names[0]) as f:
                for line in f:
                    row = dict(zip(columns, line.decode("utf-8").strip().split(",")))
                    ts = _iso_us(row["timestamp_us"])
                    writers["binance_trades"].add({
                        "source_ts": ts, "received_ts": ts,
                        "gap_flags": "archival_receive_ts_unknown",
                        "venue": "binance", "asset_id": "BTCUSDT",
                        "price": float(row["price"]), "size": float(row["quantity"]),
                        "side_field": "sell" if row["is_buyer_maker"].lower() == "true" else "buy",
                    })
    except Exception:
        for writer in writers.values():
            writer._writer.close()
        raise

    written = {name: writer.close() for name, writer in writers.items()}
    deleted: list[Path] = []
    if delete_raw:
        for path in (clob, rtds, bin_zip):
            path.unlink(missing_ok=True)
            deleted.append(path)
    return {
        "date": date,
        "rows": {name: info["rows"] for name, info in written.items()},
        "written": {name: info["path"] for name, info in written.items()},
        "deleted_raw": [str(p) for p in deleted],
    }
