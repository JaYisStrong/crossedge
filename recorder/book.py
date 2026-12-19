"""Order-book state and delta replay.

CLOB ``price_changes`` carry an absolute size at a price level, not a size
delta. ``side=BUY`` updates the bid side; ``side=SELL`` updates the ask side;
``size=0`` removes the level. The ``best_bid``/``best_ask`` fields are treated
as cross-checks only, never as state. Replays are bounds, not measurements:
the public feed shows aggregated levels, so queue position stays unknowable.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Iterable


def _num(value: Any) -> float:
    return float(Decimal(str(value)))


@dataclass
class BookState:
    bids: dict[float, float] = field(default_factory=dict)
    asks: dict[float, float] = field(default_factory=dict)

    def apply_snapshot(self, snapshot: dict[str, Any]) -> None:
        self.bids = {_num(level["price"]): _num(level["size"])
                     for level in snapshot.get("bids", [])}
        self.asks = {_num(level["price"]): _num(level["size"])
                     for level in snapshot.get("asks", [])}

    def apply_change(self, change: dict[str, Any]) -> None:
        side = str(change.get("side", "")).upper()
        price = _num(change["price"])
        size = _num(change["size"])
        target = self.bids if side == "BUY" else self.asks if side == "SELL" else None
        if target is None:
            raise ValueError(f"unknown price_change side: {side!r}")
        if size == 0:
            target.pop(price, None)
        else:
            target[price] = size

    def apply_changes(self, changes: Iterable[dict[str, Any]]) -> None:
        for change in changes:
            self.apply_change(change)

    @property
    def best_bid(self) -> float | None:
        return max(self.bids) if self.bids else None

    @property
    def best_ask(self) -> float | None:
        return min(self.asks) if self.asks else None

    def top_levels(self, n: int = 5) -> dict[str, list[dict[str, float]]]:
        bids = sorted(self.bids.items(), key=lambda kv: kv[0], reverse=True)[:n]
        asks = sorted(self.asks.items(), key=lambda kv: kv[0])[:n]
        return {
            "bids": [{"price": p, "size": s} for p, s in bids],
            "asks": [{"price": p, "size": s} for p, s in asks],
        }

    def as_dict(self) -> dict[str, dict[float, float]]:
        return {"bids": dict(self.bids), "asks": dict(self.asks)}


def replay(snapshot: dict[str, Any], changes: Iterable[dict[str, Any]]) -> BookState:
    book = BookState()
    book.apply_snapshot(snapshot)
    book.apply_changes(changes)
    return book


def compare_books(actual: BookState, expected: dict[str, Any],
                  tolerance: float = 1e-9) -> dict[str, Any]:
    """Compare a replayed book with a later snapshot, level by level."""
    exp_bids = {_num(x["price"]): _num(x["size"]) for x in expected.get("bids", [])}
    exp_asks = {_num(x["price"]): _num(x["size"]) for x in expected.get("asks", [])}
    diffs = []
    for side, got, want in (("bids", actual.bids, exp_bids),
                            ("asks", actual.asks, exp_asks)):
        for price in sorted(set(got) | set(want)):
            a, b = got.get(price), want.get(price)
            if a is None or b is None or abs(a - b) > tolerance:
                diffs.append({"side": side, "price": price, "replayed": a, "snapshot": b})
    return {"matches": not diffs, "differences": diffs,
            "n_levels_replayed": len(actual.bids) + len(actual.asks),
            "n_levels_snapshot": len(exp_bids) + len(exp_asks)}
