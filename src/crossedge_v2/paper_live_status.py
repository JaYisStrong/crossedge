"""Plain-text side-by-side status view for paper-live observation."""

from __future__ import annotations

from typing import Any, Mapping

__all__ = ["render_status"]


def _value(payload: Mapping[str, Any], key: str, default: Any = None) -> Any:
    value = payload.get(key, default)
    return default if value is None else value


def _fmt(value: Any, digits: int = 4) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, (int, float)):
        return f"{float(value):.{digits}f}"
    return str(value)


def _engine_lines(name: str, engine: Mapping[str, Any]) -> list[str]:
    reasons = engine.get("reasons") or []
    reason_text = ", ".join(str(x) for x in reasons) if reasons else "-"
    return [
        f"Engine {name}",
        f"  probability : {_fmt(engine.get('probability'))}",
        f"  fair value  : {_fmt(engine.get('fair_value'))}",
        f"  exec edge   : {_fmt(engine.get('execution_adjusted_edge'))}",
        f"  decision    : {_value(engine, 'decision', 'NO_TRADE')}",
        f"  reasons     : {reason_text}",
        f"  fills / PnL : {_value(engine, 'fills', 0)} / {_fmt(engine.get('pnl'))}",
        f"  markouts    : 1s={_fmt(engine.get('markout_1s'))} "
        f"5s={_fmt(engine.get('markout_5s'))} "
        f"30s={_fmt(engine.get('markout_30s'))} "
        f"settle={_fmt(engine.get('markout_settlement'))}",
        f"  orders/queue: {_value(engine, 'active_orders', 0)} / "
        f"{_fmt(engine.get('queue_ahead'))}",
    ]


def _pad(lines: list[str], height: int, width: int) -> list[str]:
    padded = [line[:width].ljust(width) for line in lines[:height]]
    return padded + [" " * width for _ in range(height - len(padded))]


def render_status(payload: Mapping[str, Any], width: int = 160) -> str:
    if not isinstance(payload, Mapping):
        raise ValueError("payload must be a mapping")
    if isinstance(width, bool) or not isinstance(width, int) or width < 80:
        raise ValueError("width must be an integer >= 80")
    engines = payload.get("engines")
    if not isinstance(engines, Mapping):
        raise ValueError("payload.engines must be a mapping")
    engine_a = engines.get("A") or {}
    engine_b = engines.get("B") or {}
    if not isinstance(engine_a, Mapping) or not isinstance(engine_b, Mapping):
        raise ValueError("engine status entries must be mappings")
    sources = payload.get("sources") or {}
    if not isinstance(sources, Mapping):
        sources = {}
    assumptions = payload.get("unverified_assumptions") or []
    if not isinstance(assumptions, (list, tuple)):
        assumptions = [assumptions]

    header = (
        f"{_value(payload, 'timestamp', '-')}  market={_value(payload, 'market', '-')}  "
        f"phase={_value(payload, 'phase', '-')}  "
        f"tau={_fmt(payload.get('seconds_remaining'), 1)}s  "
        f"K={_fmt(payload.get('price_to_beat'))} "
        f"({_value(payload, 'price_to_beat_source', 'unavailable')})  "
        f"quality={_value(payload, 'data_quality', '-')}"
    )
    source_line = "sources: " + "  ".join(
        f"{name}={value}" for name, value in sorted(sources.items())
    )
    assumption_line = "assumptions: " + (
        "; ".join(str(x) for x in assumptions) if assumptions else "-"
    )
    top = [
        header,
        source_line,
        assumption_line,
        f"spread={_fmt(payload.get('spread'))}  "
        f"depth={_value(payload, 'depth', '-')}",
        "-" * width,
    ]
    left_width = (width - 1) // 2
    right_width = width - 1 - left_width
    left = _engine_lines("A", engine_a)
    right = _engine_lines("B", engine_b)
    height = max(len(left), len(right))
    left = _pad(left, height, left_width)
    right = _pad(right, height, right_width)
    body = [f"{l}|{r}" for l, r in zip(left, right)]
    return "\n".join(top + body + ["-" * width])
