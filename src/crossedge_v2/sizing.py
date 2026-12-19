"""D6 dual-track sizing: 1-share unit-edge table plus $50 risk report.

The unit-edge table always reports one-share research edge independently of
whether an order is executable at the fetched per-market minimum.  The
executable-size report applies fetched per-market tick size, minimum order
size, and taker/maker fees to requested sizes, logs every non-executable
order with explicit reasons, and enforces configurable hard caps:

* per-order notional+fee: 1% of bankroll ($0.50 at $50)
* concurrent exposure: 4% of bankroll ($2.00 at $50)
* daily loss: 2% of bankroll ($1.00 at $50)
* weekly drawdown: 5% of bankroll ($2.50 at $50)

This is a paper-only risk capacity report.  It does not simulate fills, PnL,
or live realizability, and it never silently resizes an order to fit a cap or
to meet an exchange minimum.  Risk state carries exposure only; daily loss and
weekly drawdown are caller-supplied inputs until a later gated phase.
"""

from __future__ import annotations

import csv
import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

from .metadata import MarketMetadata, MetadataError, round_to_tick
from .timeutil import format_utc, parse_utc

__all__ = [
    "RiskConfig", "RiskState", "OrderIntent", "load_risk_config",
    "build_sizing_report", "render_sizing_markdown", "write_sizing_report",
]

_RISK_KEYS = frozenset({
    "schema_version", "config_version", "bankroll_usd", "max_order_fraction",
    "max_concurrent_exposure_fraction", "max_daily_loss_fraction",
    "max_weekly_drawdown_fraction", "price_rounding",
})


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


@dataclass(frozen=True)
class RiskConfig:
    bankroll_usd: float = 50.0
    max_order_fraction: float = 0.01
    max_concurrent_exposure_fraction: float = 0.04
    max_daily_loss_fraction: float = 0.02
    max_weekly_drawdown_fraction: float = 0.05
    price_rounding: str = "conservative"
    schema_version: int = 1
    config_version: str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.schema_version, bool) or self.schema_version != 1:
            raise ValueError("unsupported risk config schema_version")
        if _finite(self.bankroll_usd, "bankroll_usd") <= 0.0:
            raise ValueError("bankroll_usd must be positive")
        for name in (
            "max_order_fraction", "max_concurrent_exposure_fraction",
            "max_daily_loss_fraction", "max_weekly_drawdown_fraction",
        ):
            value = _finite(getattr(self, name), name)
            if value <= 0.0 or value > 1.0:
                raise ValueError(f"{name} must be in (0, 1]")
        if self.price_rounding not in ("conservative", "nearest"):
            raise ValueError("price_rounding must be conservative or nearest")
        if self.config_version is not None and (
            not isinstance(self.config_version, str) or not self.config_version.strip()
        ):
            raise ValueError("config_version must be nonempty")

    @property
    def max_order_usd(self) -> float:
        return self.bankroll_usd * self.max_order_fraction

    @property
    def max_concurrent_exposure_usd(self) -> float:
        return self.bankroll_usd * self.max_concurrent_exposure_fraction

    @property
    def max_daily_loss_usd(self) -> float:
        return self.bankroll_usd * self.max_daily_loss_fraction

    @property
    def max_weekly_drawdown_usd(self) -> float:
        return self.bankroll_usd * self.max_weekly_drawdown_fraction


def load_risk_config(path: str | Path) -> RiskConfig:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("risk config must be a JSON object")
    unknown = set(raw) - _RISK_KEYS
    if unknown:
        raise ValueError(f"unknown risk config keys: {sorted(unknown)}")
    missing = _RISK_KEYS - set(raw)
    if missing:
        raise ValueError(f"missing risk config keys: {sorted(missing)}")
    return RiskConfig(**raw)


@dataclass(frozen=True)
class RiskState:
    active_exposure_usd: float = 0.0
    daily_loss_usd: float = 0.0
    weekly_drawdown_usd: float = 0.0

    def __post_init__(self) -> None:
        for name in (
            "active_exposure_usd", "daily_loss_usd", "weekly_drawdown_usd",
        ):
            if _finite(getattr(self, name), name) < 0.0:
                raise ValueError(f"{name} must be non-negative")

    def to_dict(self) -> dict[str, float]:
        return {
            "active_exposure_usd": self.active_exposure_usd,
            "daily_loss_usd": self.daily_loss_usd,
            "weekly_drawdown_usd": self.weekly_drawdown_usd,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "RiskState":
        if not isinstance(payload, Mapping):
            raise ValueError("risk state must be a mapping")
        return cls(
            active_exposure_usd=_finite(
                payload.get("active_exposure_usd", 0.0), "active_exposure_usd"
            ),
            daily_loss_usd=_finite(payload.get("daily_loss_usd", 0.0), "daily_loss_usd"),
            weekly_drawdown_usd=_finite(
                payload.get("weekly_drawdown_usd", 0.0), "weekly_drawdown_usd"
            ),
        )


@dataclass(frozen=True)
class OrderIntent:
    intent_id: str
    engine: str
    market_id: str
    token_id: str
    side: str
    limit_price: float
    quantity: float
    execution_adjusted_edge: float
    liquidity_role: str = "maker"

    def __post_init__(self) -> None:
        for name in ("intent_id", "engine", "market_id", "token_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be nonempty")
        if self.side not in ("BUY", "SELL"):
            raise ValueError("side must be BUY or SELL")
        if self.liquidity_role not in ("maker", "taker"):
            raise ValueError("liquidity_role must be maker or taker")
        price = _finite(self.limit_price, "limit_price")
        if price < 0.0 or price > 1.0:
            raise ValueError("limit_price must be in [0, 1]")
        if _finite(self.quantity, "quantity") <= 0.0:
            raise ValueError("quantity must be positive")
        _finite(self.execution_adjusted_edge, "execution_adjusted_edge")


def _log_entry(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "intent_id": row["intent_id"],
        "engine": row["engine"],
        "market_id": row["market_id"],
        "token_id": row["token_id"],
        "requested_quantity": row["quantity"],
        "quantity": row["quantity"],
        "rounded_limit_price": row["rounded_limit_price"],
        "min_order_size": row["min_order_size"],
        "order_cost_usd": row["order_cost_usd"],
        "reasons": list(row["reasons"]),
    }


def build_sizing_report(
    intents: Iterable[OrderIntent],
    metadata_by_market: Mapping[str, MarketMetadata],
    config: RiskConfig,
    *,
    initial_state: RiskState | None = None,
    generated_at: Any = None,
) -> dict[str, Any]:
    if not isinstance(config, RiskConfig):
        raise ValueError("config must be RiskConfig")
    if not isinstance(metadata_by_market, Mapping):
        raise ValueError("metadata_by_market must be a mapping")
    for market_id, metadata in metadata_by_market.items():
        if not isinstance(market_id, str) or not isinstance(metadata, MarketMetadata):
            raise ValueError("metadata_by_market must map str to MarketMetadata")
    if initial_state is None:
        state = RiskState()
    elif isinstance(initial_state, RiskState):
        state = initial_state
    else:
        raise ValueError("initial_state must be RiskState")
    timestamp = parse_utc(generated_at, field="generated_at") if generated_at is not None \
        else datetime.now(timezone.utc)

    per_order_cap = config.max_order_usd
    concurrent_cap = config.max_concurrent_exposure_usd
    daily_cap = config.max_daily_loss_usd
    weekly_cap = config.max_weekly_drawdown_usd

    unit_rows: list[dict[str, Any]] = []
    risk_rows: list[dict[str, Any]] = []
    non_executable: list[dict[str, Any]] = []

    for intent in intents:
        if not isinstance(intent, OrderIntent):
            raise ValueError("intents must be OrderIntent instances")
        metadata = metadata_by_market.get(intent.market_id)
        tick_size = metadata.tick_size if metadata is not None else None
        min_size = metadata.min_order_size if metadata is not None else None
        rounded_price: float | None = None
        if metadata is not None and tick_size is not None:
            rounded_price = round_to_tick(
                intent.limit_price, tick_size, side=intent.side,
                mode=config.price_rounding,
            )

        fee_per_share: float | None = None
        if metadata is not None and metadata.execution_verified \
                and rounded_price is not None:
            try:
                fee_per_share = metadata.fee_schedule.fee_per_share(
                    rounded_price, role=intent.liquidity_role
                )
            except (MetadataError, ValueError):
                fee_per_share = None

        unit_rows.append({
            "intent_id": intent.intent_id,
            "engine": intent.engine,
            "market_id": intent.market_id,
            "token_id": intent.token_id,
            "side": intent.side,
            "liquidity_role": intent.liquidity_role,
            "unit_quantity": 1.0,
            "raw_limit_price": intent.limit_price,
            "tick_size": tick_size,
            "rounded_limit_price": rounded_price,
            "execution_adjusted_edge_per_share": intent.execution_adjusted_edge,
            "fee_per_share": fee_per_share,
            "minimum_order_size": min_size,
            "meets_exchange_minimum": bool(
                min_size is not None and min_size <= 1.0
            ),
            "research_mode": "unit_edge_1_share",
            "paper_only": True,
        })

        reasons: list[str] = []
        notional: float | None = None
        estimated_fee: float | None = None
        order_cost: float | None = None
        projected: float | None = None
        state_before = state.to_dict()

        if metadata is None:
            reasons.append("market_metadata_missing")
        else:
            if not metadata.execution_verified:
                reasons.append("market_metadata_unverified")
            if min_size is not None and intent.quantity < min_size:
                reasons.append("below_fetched_min_order_size")
            if rounded_price is not None:
                notional = intent.quantity * rounded_price
            if metadata.execution_verified and rounded_price is not None:
                try:
                    estimated_fee = metadata.fee_schedule.fee_for_shares(
                        intent.quantity, rounded_price,
                        role=intent.liquidity_role,
                    )
                except (MetadataError, ValueError):
                    estimated_fee = None
                    reasons.append("fee_schedule_incompatible")
                if estimated_fee is not None:
                    order_cost = notional + estimated_fee
            if order_cost is not None:
                if order_cost > per_order_cap + 1e-9:
                    reasons.append("per_order_cap_exceeded")
                projected = state.active_exposure_usd + order_cost
                if projected > concurrent_cap + 1e-9:
                    reasons.append("max_concurrent_exposure_exceeded")
            if state.daily_loss_usd >= daily_cap - 1e-9:
                reasons.append("max_daily_loss_reached")
            if state.weekly_drawdown_usd >= weekly_cap - 1e-9:
                reasons.append("max_weekly_drawdown_reached")

        reasons = list(dict.fromkeys(reasons))
        executable = not reasons
        if executable and order_cost is not None:
            new_state = RiskState(
                active_exposure_usd=state.active_exposure_usd + order_cost,
                daily_loss_usd=state.daily_loss_usd,
                weekly_drawdown_usd=state.weekly_drawdown_usd,
            )
        else:
            new_state = state
        state = new_state

        row = {
            "intent_id": intent.intent_id,
            "engine": intent.engine,
            "market_id": intent.market_id,
            "token_id": intent.token_id,
            "side": intent.side,
            "liquidity_role": intent.liquidity_role,
            "quantity": intent.quantity,
            "raw_limit_price": intent.limit_price,
            "tick_size": tick_size,
            "rounded_limit_price": rounded_price,
            "min_order_size": min_size,
            "fee_taker_rate": (
                metadata.fee_schedule.rate if metadata is not None else None
            ),
            "execution_adjusted_edge_per_share": intent.execution_adjusted_edge,
            "notional_usd": notional,
            "estimated_fee_usd": estimated_fee,
            "order_cost_usd": order_cost,
            "projected_exposure_usd": projected,
            "per_order_cap_usd": per_order_cap,
            "max_concurrent_exposure_usd": concurrent_cap,
            "max_daily_loss_usd": daily_cap,
            "max_weekly_drawdown_usd": weekly_cap,
            "executable": executable,
            "non_executable": not executable,
            "status": "executable_size_eligible" if executable else "non_executable",
            "reasons": reasons,
            "paper_only": True,
            "state_before": state_before,
            "state_after": state.to_dict(),
        }
        risk_rows.append(row)
        if not executable:
            non_executable.append(_log_entry(row))

    reason_counts: dict[str, int] = {}
    for entry in non_executable:
        for reason in entry["reasons"]:
            reason_counts[reason] = reason_counts.get(reason, 0) + 1

    header = {
        "mode": "paper_only",
        "paper_only": True,
        "bankroll_usd": config.bankroll_usd,
        "per_order_cap_usd": per_order_cap,
        "max_concurrent_exposure_usd": concurrent_cap,
        "max_daily_loss_usd": daily_cap,
        "max_weekly_drawdown_usd": weekly_cap,
        "fraction_caps": {
            "per_order": config.max_order_fraction,
            "concurrent_exposure": config.max_concurrent_exposure_fraction,
            "daily_loss": config.max_daily_loss_fraction,
            "weekly_drawdown": config.max_weekly_drawdown_fraction,
        },
        "price_rounding": config.price_rounding,
        "min_order_size_policy": (
            "per-market fetched orderMinSize; never hardcoded or silently resized"
        ),
        "tick_size_policy": "per-market fetched tick; BUY floor, SELL ceil",
        "fee_source_policy": "Gamma feeSchedule authoritative; CLOB fees ignored",
        "live_realizability_claimed": False,
        "unverified_assumptions": [
            "unit-edge table is a 1-share research signal, not an executable order",
            "no order-book fill, queue position, or PnL simulation is performed",
            "fees use the fetched Gamma schedule and conservative limit rounding",
            "daily loss and weekly drawdown are supplied state, not realized PnL",
            "paper-only; live realizability is neither claimed nor tested",
        ],
    }
    return {
        "schema_version": 1,
        "report_type": "crossedge_v2_phase2_dual_track_sizing",
        "paper_only": True,
        "generated_at": format_utc(timestamp),
        "config_version": config.config_version,
        "header": header,
        "unit_edge_table": unit_rows,
        "executable_risk_report": risk_rows,
        "non_executable_orders": non_executable,
        "summary": {
            "unit_edge_rows": len(unit_rows),
            "executable_risk_rows": len(risk_rows),
            "executable_eligible": sum(1 for row in risk_rows if row["executable"]),
            "non_executable": len(non_executable),
            "non_executable_reason_counts": reason_counts,
            "final_risk_state": state.to_dict(),
        },
    }


def render_sizing_markdown(report: Mapping[str, Any]) -> str:
    header = report["header"]
    lines: list[str] = [
        "# CrossEdge v2 Phase 2 Dual-Track Sizing Report",
        "",
        "Paper-only risk capacity report. No live orders, fills, or PnL.",
        "",
        f"- Generated: `{report['generated_at']}`",
        f"- Bankroll: `${header['bankroll_usd']}`",
        f"- Per-order cap: `${header['per_order_cap_usd']}`",
        f"- Concurrent exposure cap: `${header['max_concurrent_exposure_usd']}`",
        f"- Daily loss cap: `${header['max_daily_loss_usd']}`",
        f"- Weekly drawdown cap: `${header['max_weekly_drawdown_usd']}`",
        f"- Minimum order policy: {header['min_order_size_policy']}",
        f"- Live realizability claimed: {header['live_realizability_claimed']}",
        "",
        "## Unit-edge 1-share research table",
        "",
        "| intent | engine | market | side | unit qty | rounded px | edge/share | min size | meets min |",
        "|---|---|---|---|---:|---:|---:|---:|---|",
    ]
    for row in report["unit_edge_table"]:
        lines.append(
            "| {intent_id} | {engine} | {market_id} | {side}/{liquidity_role} | "
            "{unit_quantity} | {rounded_limit_price} | "
            "{execution_adjusted_edge_per_share} | {minimum_order_size} | "
            "{meets_exchange_minimum} |".format(**row)
        )
    lines.extend([
        "",
        f"## Executable-size ${header['bankroll_usd']:g} risk report",
        "",
        "| intent | qty | rounded px | notional | fee | order cost | executable | reasons |",
        "|---|---:|---:|---:|---:|---:|---|---|",
    ])
    for row in report["executable_risk_report"]:
        lines.append(
            "| {intent_id} | {quantity} | {rounded_limit_price} | "
            "{notional_usd} | {estimated_fee_usd} | {order_cost_usd} | "
            "{executable} | {reasons} |".format(
                **{**row, "reasons": ", ".join(row["reasons"]) or "-"}
            )
        )
    lines.extend(["", "## Non-executable order log", ""])
    if not report["non_executable_orders"]:
        lines.append("No non-executable orders.")
    else:
        for entry in report["non_executable_orders"]:
            lines.append(
                f"- `{entry['intent_id']}` qty={entry['quantity']} "
                f"min={entry['min_order_size']} reasons="
                f"{', '.join(entry['reasons'])}"
            )
    lines.extend([
        "",
        "## Summary",
        "",
        "```json",
        json.dumps(report["summary"], indent=2, sort_keys=True),
        "```",
        "",
    ])
    return "\n".join(lines)


def _csv_value(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, separators=(",", ":"), sort_keys=True)
    return value


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    fieldnames: list[str] = []
    for row in rows:
        for key in row:
            if key not in fieldnames:
                fieldnames.append(key)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames or ["intent_id"])
        writer.writeheader()
        for row in rows:
            writer.writerow({key: _csv_value(row.get(key)) for key in fieldnames})


def write_sizing_report(report: Mapping[str, Any], directory: str | Path) -> dict[str, Path]:
    out = Path(directory)
    out.mkdir(parents=True, exist_ok=True)
    json_path = out / "sizing_report.json"
    json_path.write_text(
        json.dumps(report, indent=2, sort_keys=True), encoding="utf-8"
    )
    unit_path = out / "unit_edge.csv"
    risk_path = out / "executable_risk.csv"
    non_exec_path = out / "non_executable_orders.csv"
    md_path = out / "sizing_report.md"
    _write_csv(unit_path, list(report["unit_edge_table"]))
    _write_csv(risk_path, list(report["executable_risk_report"]))
    _write_csv(non_exec_path, list(report["non_executable_orders"]))
    md_path.write_text(render_sizing_markdown(report), encoding="utf-8")
    return {
        "json": json_path,
        "unit_edge_csv": unit_path,
        "executable_risk_csv": risk_path,
        "non_executable_csv": non_exec_path,
        "markdown": md_path,
    }
