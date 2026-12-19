"""Phase 0 recorder entry point (public endpoints only, no keys).

Usage: python -m recorder.run --seconds 180
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
from typing import Any

import httpx

from .book import BookState
from .discovery import discover_active_markets, utc_now_epoch
from .feasibility import capital_limits, evaluate_feasibility
from .preflight import BINANCE_WS, CLOB_WS
from .storage import ParquetWriter, RawWriter, utc_iso
from .ws import FeedClient, source_ts_from_ms


def _mid(spec: Any) -> float:
    from .discovery import GAMMA_EVENTS
    m = spec.raw["market"]
    best_bid, best_ask = m.get("bestBid"), m.get("bestAsk")
    if best_bid and best_ask:
        return (float(best_bid) + float(best_ask)) / 2
    prices = m.get("outcomePrices")
    if isinstance(prices, str):
        prices = json.loads(prices)
    if prices:
        return float(prices[0])
    return 0.5


def make_handlers(raw: RawWriter, parsed: ParquetWriter,
                  books: dict[str, BookState]) -> tuple[Any, Any]:
    async def binance_handler(msg: Any, received: str, gaps: list[str]) -> None:
        if not isinstance(msg, dict) or "data" not in msg:
            return
        channel = str(msg.get("stream", "unknown"))
        data = msg["data"]
        source_ts = source_ts_from_ms(data.get("T"))
        raw.write("binance", channel, msg, source_ts, received, gaps)
        if "b" in data and "a" in data:
            parsed.add("ticks", {
                "source_ts": source_ts, "received_ts": received,
                "gap_flags": ",".join(gaps), "venue": "binance",
                "symbol": data.get("s"), "bid": float(data["b"]),
                "ask": float(data["a"]), "bid_size": float(data.get("B", 0)),
                "ask_size": float(data.get("A", 0)),
            })
        elif "p" in data and "t" in data:
            parsed.add("trades", {
                "source_ts": source_ts, "received_ts": received,
                "gap_flags": ",".join(gaps), "venue": "binance",
                "asset_id": data.get("s"), "price": float(data["p"]),
                "size": float(data.get("q", 0)),
                "side_field": "buy" if data.get("m") is False else "sell",
            })

    async def clob_handler(msg: Any, received: str, gaps: list[str]) -> None:
        if isinstance(msg, list):  # book snapshot
            if not msg or "bids" not in msg[0]:
                return
            snap = msg[0]
            asset = str(snap.get("asset_id", ""))
            source_ts = source_ts_from_ms(snap.get("timestamp"))
            raw.write("clob", "book_snapshot", msg, source_ts, received, gaps)
            book = books.setdefault(asset, BookState())
            book.apply_snapshot(snap)
            top = book.top_levels(5)
            parsed.add("book_updates", {
                "source_ts": source_ts, "received_ts": received,
                "gap_flags": ",".join(gaps), "venue": "clob", "asset_id": asset,
                "event_type": "book_snapshot",
                "top_bids_json": json.dumps(top["bids"]),
                "top_asks_json": json.dumps(top["asks"]),
                "best_bid": book.best_bid, "best_ask": book.best_ask,
            })
            return
        if not isinstance(msg, dict):
            return
        source_ts = source_ts_from_ms(msg.get("timestamp"))
        raw.write("clob", str(msg.get("event_type", "message")), msg,
                  source_ts, received, gaps)
        if "price_changes" in msg:
            by_asset: dict[str, list[dict[str, Any]]] = {}
            for change in msg["price_changes"]:
                by_asset.setdefault(str(change["asset_id"]), []).append(change)
            for asset, changes in by_asset.items():
                book = books.setdefault(asset, BookState())
                book.apply_changes(changes)
                top = book.top_levels(5)
                parsed.add("book_updates", {
                    "source_ts": source_ts, "received_ts": received,
                    "gap_flags": ",".join(gaps), "venue": "clob", "asset_id": asset,
                    "event_type": "price_changes",
                    "top_bids_json": json.dumps(top["bids"]),
                    "top_asks_json": json.dumps(top["asks"]),
                    "best_bid": book.best_bid, "best_ask": book.best_ask,
                })
        elif "price" in msg and "asset_id" in msg:
            parsed.add("trades", {
                "source_ts": source_ts, "received_ts": received,
                "gap_flags": ",".join(gaps), "venue": "clob",
                "asset_id": str(msg["asset_id"]), "price": float(msg["price"]),
                "size": float(msg.get("size") or 0),
                "side_field": str(msg.get("side", "")),
            })

    return binance_handler, clob_handler


async def record(seconds: int, market_count: int, data_root: Path) -> dict[str, Any]:
    raw = RawWriter(data_root / "raw")
    parsed = ParquetWriter(data_root / "parsed")
    books: dict[str, BookState] = {}
    received = utc_iso()

    with httpx.Client(follow_redirects=True) as client:
        specs = discover_active_markets(client, utc_now_epoch(), lookahead=6)
    specs = specs[:market_count]
    for spec in specs:
        price = _mid(spec)
        parsed.add("markets", {
            "source_ts": None, "received_ts": received, "gap_flags": "",
            "slug": spec.slug, "condition_id": spec.condition_id,
            "yes_token_id": spec.yes_token_id, "no_token_id": spec.no_token_id,
            "settlement_source": spec.settlement_source,
            "settlement_timestamp": spec.settlement_timestamp,
            "equality_is_up": spec.equality_is_up,
            "fee_rate": spec.fee_rate, "tick_size": spec.tick_size,
            "min_order_size": spec.min_order_size,
            "simulation_eligible": spec.simulation_eligible,
            "exclude_reasons": " | ".join(spec.exclude_reasons),
        })
        feas = evaluate_feasibility(spec, price)
        parsed.add("feasibility", {
            "source_ts": None, "received_ts": received, "gap_flags": "",
            "slug": feas["slug"], "condition_id": feas["condition_id"],
            "capital": feas["capital"],
            "max_per_order_usdc": feas["max_per_order_usdc"],
            "price": feas["price"],
            "min_order_size_shares": feas["min_order_size_shares"],
            "minimum_order_cost_usdc": feas["minimum_order_cost_usdc"],
            "feasible": feas["feasible"], "recording_blocked": False,
        })

    async def on_gap(kind: str, detail: str, ts: str) -> None:
        parsed.add("gaps", {"source_ts": None, "received_ts": ts,
                            "gap_flags": kind, "source": kind, "detail": detail})

    binance_handler, clob_handler = make_handlers(raw, parsed, books)
    assets = [t for s in specs for t in (s.yes_token_id, s.no_token_id) if t]
    clients = [
        FeedClient("binance", BINANCE_WS, binance_handler, on_gap=on_gap),
        FeedClient("clob", CLOB_WS, clob_handler,
                   subscribe={"assets_ids": assets, "type": "market"}, on_gap=on_gap),
    ]
    stop = asyncio.Event()
    tasks = [asyncio.create_task(c.run(stop)) for c in clients]
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass
    stop.set()
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    written = parsed.flush()
    raw.close()

    summary = {
        "seconds": seconds,
        "markets": [s.as_dict() for s in specs],
        "capital_limits": capital_limits(),
        "feasibility": [evaluate_feasibility(s, _mid(s)) for s in specs],
        "frames": {c.name: c.frames for c in clients},
        "gaps": {c.name: c.gaps for c in clients},
        "parquet_files": {k: str(v) for k, v in written.items()},
    }
    out = data_root / "phase0_summary.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2, default=str))
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--markets", type=int, default=1)
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    args = parser.parse_args()
    summary = asyncio.run(record(args.seconds, args.markets, args.data_root))
    print(json.dumps({
        "seconds": summary["seconds"], "frames": summary["frames"],
        "gaps": summary["gaps"], "parquet_files": summary["parquet_files"],
        "feasibility": summary["feasibility"],
        "simulation_eligible": [m["simulation_eligible"] for m in summary["markets"]],
        "exclude_reasons": [m["exclude_reasons"] for m in summary["markets"]],
    }, indent=2, default=str))


if __name__ == "__main__":  # pragma: no cover - manual entry point
    main()
