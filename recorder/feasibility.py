"""$50 capital feasibility log (SPEC section 9).

This is logged alongside recording and never blocks unit-share data capture.
"""

from __future__ import annotations

from typing import Any

from .discovery import MarketSpec

CAPITAL = 50.0
MAX_ORDER_FRACTION = 0.01
MAX_CONCURRENT_FRACTION = 0.04
MAX_DAILY_LOSS_FRACTION = 0.02
MAX_WEEKLY_DRAWDOWN_FRACTION = 0.05


def evaluate_feasibility(market: MarketSpec, price: float,
                         capital: float = CAPITAL,
                         max_order_fraction: float = MAX_ORDER_FRACTION) -> dict[str, Any]:
    """Compare the 1% order cap with one venue-minimum order at ``price``."""
    max_per_order = capital * max_order_fraction
    min_cost = float(market.min_order_size or 0) * float(price)
    return {
        "slug": market.slug,
        "condition_id": market.condition_id,
        "capital": capital,
        "max_order_fraction": max_order_fraction,
        "max_per_order_usdc": max_per_order,
        "price": price,
        "min_order_size_shares": market.min_order_size,
        "minimum_order_cost_usdc": round(min_cost, 6),
        "feasible": bool(market.min_order_size) and min_cost <= max_per_order,
        "recording_blocked": False,
        "note": "infeasible markets are still fully recorded; no limit is raised to force a trade",
    }


def capital_limits(capital: float = CAPITAL) -> dict[str, float]:
    return {
        "capital": capital,
        "max_per_order": capital * MAX_ORDER_FRACTION,
        "max_concurrent_exposure": capital * MAX_CONCURRENT_FRACTION,
        "max_daily_loss": capital * MAX_DAILY_LOSS_FRACTION,
        "max_weekly_drawdown": capital * MAX_WEEKLY_DRAWDOWN_FRACTION,
        "leverage": 0.0,
    }
