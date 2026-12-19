"""Read-only helpers for the Phase 0 dashboard.

Every query is a SELECT against local Parquet files; nothing here writes.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_HOLDOUT = ROOT / "config" / "holdout.json"
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
TABLES = ("book_updates", "trades", "price_feed", "binance_trades",
          "ticks", "markets", "feasibility", "gaps")


def holdout_dates(path: Path = DEFAULT_HOLDOUT) -> set[str]:
    """Sealed dates that the dashboard must never offer or query."""
    if not Path(path).exists():
        return set()
    data = json.loads(Path(path).read_text())
    return set(data.get("dates") or [])


def safe_days(parsed_root: Path, holdout_path: Path = DEFAULT_HOLDOUT) -> list[str]:
    if not parsed_root.exists():
        return []
    sealed = holdout_dates(holdout_path)
    return sorted({p.parent.name for p in parsed_root.glob("*/book_updates.parquet")
                   if DATE_RE.match(p.parent.name) and p.parent.name not in sealed})


def window_epochs(date: str) -> list[int]:
    """The 288 five-minute window-start epochs for a UTC date."""
    base = int(datetime.fromisoformat(date + "T00:00:00+00:00").timestamp())
    return [base + k * 300 for k in range(288)]


def parquet_ref(parsed_root: Path, table: str, days: list[str]) -> str:
    """Build a read_parquet() reference from validated UTC date directories."""
    if table not in TABLES:
        raise ValueError(f"unknown table: {table}")
    paths = []
    for day in days:
        if not DATE_RE.match(day):
            raise ValueError(f"invalid date: {day}")
        path = parsed_root / day / f"{table}.parquet"
        if path.exists():
            paths.append(path)
    if not paths:
        return "NULL"
    return "read_parquet([" + ", ".join("'" + str(p) + "'" for p in paths) + "])"


def query(sql: str):
    """Run one SELECT in an in-memory DuckDB connection and return a DataFrame."""
    if not sql.lstrip().upper().startswith("SELECT"):
        raise ValueError("dashboard only permits SELECT queries")
    with duckdb.connect(database=":memory:") as conn:
        return conn.execute(sql).df()


def _epoch(iso: str) -> int:
    return int(datetime.fromisoformat(str(iso).replace("Z", "+00:00")).timestamp())


def _top_levels(blob: str | None):
    if not blob:
        return ()
    rows = json.loads(blob)
    return tuple((float(x["price"]), float(x["size"])) for x in rows)


def load_window_data(date: str, epoch: int, parsed_root: Path,
                     up_token: str | None = None) -> dict[str, Any]:
    """Read-only load of one 5-minute window from local Parquet.

    Returns spot/twap points, the start TWAP K, recorded TWAP near end, and
    YES book best bid/ask/mid with a SPEC 16.2 quality state. No network, no
    writes, and no orders. Holdout dates are refused by the caller's picker.
    """
    if not DATE_RE.match(date):
        raise ValueError(f"invalid date: {date}")
    start, end = epoch, epoch + 300
    out: dict[str, Any] = {"date": date, "start": start, "end": end,
                           "spot": [], "twap": [], "K": None,
                           "final_twap": None, "book": []}

    feed = parquet_ref(parsed_root, "price_feed", [date])
    if feed != "NULL":
        df = query(f"""
            SELECT source_ts, topic, value FROM {feed}
            WHERE topic IN ('crypto_prices_chainlink', 'crypto_prices_twap_sixty')
              AND source_ts LIKE '{date}%'
            ORDER BY source_ts
        """)
        for row in df.to_dict("records"):
            if row["value"] is None:
                continue
            t = _epoch(row["source_ts"])
            if start - 300 <= t <= end + 5:
                point = (t, float(row["value"]))
                if row["topic"] == "crypto_prices_chainlink":
                    out["spot"].append(point)
                else:
                    out["twap"].append(point)

    def nearest(points, target, tol=2000):
        cands = [p for p in points if abs(p[0] * 1000 - target) <= tol]
        return min(cands, key=lambda p: abs(p[0] * 1000 - target))[1] if cands else None

    out["K"] = nearest(out["twap"], start * 1000)
    out["final_twap"] = nearest(out["twap"], end * 1000)

    if up_token and re.fullmatch(r"\d+", str(up_token)):
        book = parquet_ref(parsed_root, "book_updates", [date])
        if book != "NULL":
            df = query(f"""
                SELECT source_ts, event_type, best_bid, best_ask,
                       top_bids_json, top_asks_json
                FROM {book}
                WHERE asset_id = '{up_token}' AND source_ts LIKE '{date}%'
                ORDER BY source_ts
            """)
            prev_top = None
            prev_best = None
            state = "invalid"
            for row in df.to_dict("records"):
                if row["event_type"] == "book_snapshot":
                    top = (_top_levels(row["top_bids_json"]),
                           _top_levels(row["top_asks_json"]))
                    best = (row["best_bid"], row["best_ask"])
                    if prev_top is None:
                        state = "verified"
                    elif (prev_best[0] != best[0]) or (prev_best[1] != best[1]):
                        state = "invalid"
                    elif prev_top != top:
                        state = "degraded"
                    else:
                        state = "verified"
                    prev_top, prev_best = top, best
                t = _epoch(row["source_ts"])
                if start <= t <= end:
                    bid, ask = row["best_bid"], row["best_ask"]
                    out["book"].append({
                        "t": t, "tau": end - t, "bid": bid, "ask": ask,
                        "mid": (bid + ask) / 2 if bid is not None and ask is not None else None,
                        "state": state,
                    })
    return out
