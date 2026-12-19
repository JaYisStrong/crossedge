"""Strict UTC timestamp helpers.

All timestamps are timezone-aware UTC. Missing source timestamps are never
replaced with local wall-clock time; callers must carry a missing flag instead.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

UTC = timezone.utc


class TimestampError(ValueError):
    """Raised when a timestamp is missing (where required), naive, or invalid."""


def parse_utc(value: Any, *, field: str = "timestamp") -> datetime:
    """Parse an aware datetime or ISO-8601 string and return UTC.

    Naive strings/datetimes are rejected: accepting them would silently mix
    local time with UTC in a research dataset.
    """
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise TimestampError(f"{field}: empty timestamp")
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise TimestampError(f"{field}: invalid ISO timestamp {value!r}") from exc
    else:
        raise TimestampError(f"{field}: expected aware datetime or ISO string, "
                             f"got {type(value).__name__}")
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise TimestampError(f"{field}: naive timestamp is not allowed; provide UTC")
    return dt.astimezone(UTC)


def format_utc(value: datetime) -> str:
    """Format an aware datetime as UTC ISO-8601 with milliseconds and Z."""
    dt = parse_utc(value)
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def format_optional_utc(value: datetime | None) -> str | None:
    return None if value is None else format_utc(value)


def now_utc() -> datetime:
    return datetime.now(UTC)


def from_epoch_millis(value: Any, *, field: str = "epoch_millis") -> datetime | None:
    """Convert a positive epoch-millisecond value to UTC, or None if absent.

    ``None``, empty strings, and ``0`` mean "not provided". They never turn into
    the current wall clock. Malformed values raise TimestampError.
    """
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        raw: Any = text
    else:
        raw = value
    if isinstance(raw, bool):
        raise TimestampError(f"{field}: boolean is not a timestamp")
    try:
        number = float(raw)
    except (TypeError, ValueError) as exc:
        raise TimestampError(f"{field}: invalid epoch milliseconds {value!r}") from exc
    if not math.isfinite(number):
        raise TimestampError(f"{field}: non-finite epoch milliseconds {value!r}")
    if number == 0:
        return None
    if number < 0:
        raise TimestampError(f"{field}: negative epoch milliseconds {value!r}")
    try:
        return datetime.fromtimestamp(number / 1000.0, tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise TimestampError(f"{field}: out-of-range epoch milliseconds {value!r}") from exc


def from_epoch_seconds(value: Any, *, field: str = "epoch_seconds") -> datetime | None:
    """Convert a positive epoch-second value to UTC, or None if absent."""
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        raw: Any = text
    else:
        raw = value
    if isinstance(raw, bool):
        raise TimestampError(f"{field}: boolean is not a timestamp")
    try:
        number = float(raw)
    except (TypeError, ValueError) as exc:
        raise TimestampError(f"{field}: invalid epoch seconds {value!r}") from exc
    if not math.isfinite(number):
        raise TimestampError(f"{field}: non-finite epoch seconds {value!r}")
    if number == 0:
        return None
    if number < 0:
        raise TimestampError(f"{field}: negative epoch seconds {value!r}")
    try:
        return datetime.fromtimestamp(number, tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise TimestampError(f"{field}: out-of-range epoch seconds {value!r}") from exc
