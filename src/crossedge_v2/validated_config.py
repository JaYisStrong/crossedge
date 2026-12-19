"""Strict JSON loading for Phase 3 dataclass configuration.

Unknown keys are rejected so a typo can never silently fall back to a default.
Missing keys use the dataclass defaults, which the documentation treats as
research hypotheses rather than claims of optimal values.
"""

from __future__ import annotations

import json
from dataclasses import fields
from pathlib import Path
from typing import Any, Iterable, TypeVar

__all__ = ["load_dataclass_config"]

T = TypeVar("T")


def load_dataclass_config(
    path: str | Path,
    cls: type[T],
    *,
    tuple_fields: Iterable[str] = (),
) -> T:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"{cls.__name__} config must be a JSON object")
    known = {item.name for item in fields(cls)}
    unknown = set(raw) - known
    if unknown:
        raise ValueError(f"unknown {cls.__name__} config keys: {sorted(unknown)}")
    payload: dict[str, Any] = dict(raw)
    for name in tuple_fields:
        if name in payload:
            if not isinstance(payload[name], list):
                raise ValueError(f"{name} must be a JSON list")
            payload[name] = tuple(payload[name])
    return cls(**payload)
