"""Fail-closed holdout guard for sealed research dates.

The guard reads ``config/holdout.json`` (or the configured path) and refuses
every date inside the declared sealed range, as well as every explicitly
listed date. Missing or malformed configuration raises; it never defaults to
"nothing is sealed".
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .timeutil import TimestampError, parse_utc


class HoldoutConfigError(ValueError):
    """Missing, malformed, or inconsistent holdout configuration."""


@dataclass(frozen=True)
class HoldoutGuard:
    start: date
    end: date
    dates: frozenset[str]
    dataset: str | None = None
    source_path: str | None = None

    @classmethod
    def load(cls, path: str | Path) -> "HoldoutGuard":
        path = Path(path)
        if not path.exists():
            raise HoldoutConfigError(f"required holdout config is missing: {path}")
        try:
            raw = path.read_text(encoding="utf-8")
            data: Any = json.loads(raw)
        except (OSError, json.JSONDecodeError) as exc:
            raise HoldoutConfigError(f"malformed holdout config {path}: {exc}") from exc
        if not isinstance(data, dict):
            raise HoldoutConfigError("malformed holdout config: expected JSON object")
        for key in ("holdout_start", "holdout_end", "dates"):
            if key not in data:
                raise HoldoutConfigError(
                    f"malformed holdout config: missing field {key!r}")
        try:
            start = date.fromisoformat(str(data["holdout_start"]))
            end = date.fromisoformat(str(data["holdout_end"]))
        except ValueError as exc:
            raise HoldoutConfigError(
                f"malformed holdout config: invalid date: {exc}") from exc
        if start > end:
            raise HoldoutConfigError(
                f"malformed holdout config: range order is invalid "
                f"({start} is after {end})")
        if not isinstance(data["dates"], list):
            raise HoldoutConfigError("malformed holdout config: dates must be a list")
        parsed_dates: set[str] = set()
        for value in data["dates"]:
            if not isinstance(value, str):
                raise HoldoutConfigError(
                    "malformed holdout config: each date must be an ISO string")
            try:
                parsed_dates.add(date.fromisoformat(value).isoformat())
            except ValueError as exc:
                raise HoldoutConfigError(
                    f"malformed holdout config: invalid date {value!r}") from exc
        expected = {
            (start + timedelta(days=i)).isoformat()
            for i in range((end - start).days + 1)
        }
        if not expected <= parsed_dates:
            missing = sorted(expected - parsed_dates)
            raise HoldoutConfigError(
                "malformed holdout config: holdout date list does not cover the "
                f"declared range; missing {', '.join(missing[:5])}"
                + ("..." if len(missing) > 5 else ""))
        dataset = data.get("dataset")
        return cls(
            start=start,
            end=end,
            dates=frozenset(parsed_dates),
            dataset=str(dataset) if dataset is not None else None,
            source_path=str(path),
        )

    @staticmethod
    def _to_date(value: Any, field: str = "date") -> date:
        if isinstance(value, datetime):
            if value.tzinfo is None or value.utcoffset() is None:
                raise HoldoutConfigError(
                    f"{field}: naive datetime is not allowed for holdout checks")
            return value.astimezone(timezone.utc).date()
        if isinstance(value, date):
            return value
        if isinstance(value, str):
            text = value.strip()
            if not text:
                raise HoldoutConfigError(f"{field}: empty date")
            if len(text) == 10 and text[4] == "-" and text[7] == "-":
                try:
                    return date.fromisoformat(text)
                except ValueError as exc:
                    raise HoldoutConfigError(
                        f"{field}: invalid date {value!r}") from exc
            try:
                dt = parse_utc(text, field=field)
            except TimestampError as exc:
                raise HoldoutConfigError(str(exc)) from exc
            return dt.date()
        raise HoldoutConfigError(
            f"{field}: expected date, aware datetime, or ISO timestamp string; "
            f"got {type(value).__name__}")

    def is_sealed(self, value: Any) -> bool:
        d = self._to_date(value)
        return d.isoformat() in self.dates or self.start <= d <= self.end

    def require_allowed(self, *values: Any) -> None:
        refused: list[str] = []
        for value in values:
            d = self._to_date(value)
            if d.isoformat() in self.dates or self.start <= d <= self.end:
                refused.append(d.isoformat())
        if refused:
            raise PermissionError(
                "refusing sealed holdout date(s): "
                + ", ".join(sorted(set(refused)))
                + f" (sealed range {self.start.isoformat()}..{self.end.isoformat()}); "
                "holdout stays sealed until final evaluation")

    def allowed(self, value: Any) -> bool:
        return not self.is_sealed(value)
