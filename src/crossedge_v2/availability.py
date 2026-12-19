"""Look-ahead safety: availability is decided by local receive time only."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Iterable

from .timeutil import parse_utc


def _received_timestamp(event_or_row: Any) -> Any:
    if isinstance(event_or_row, dict):
        if "received_timestamp" not in event_or_row:
            raise KeyError("event row has no received_timestamp")
        return event_or_row["received_timestamp"]
    if hasattr(event_or_row, "received_timestamp"):
        return getattr(event_or_row, "received_timestamp")
    raise TypeError("expected CanonicalEvent or event row dict")


def available_as_of(event_or_row: Any, as_of: Any) -> bool:
    """True iff the event was received no later than ``as_of`` (UTC).

    Never consults ``source_timestamp``: venue time can precede local receive
    time by an unknown network/collector delay.
    """
    received = parse_utc(_received_timestamp(event_or_row),
                         field="received_timestamp")
    cutoff = parse_utc(as_of, field="as_of")
    return received <= cutoff


def filter_available(events: Iterable[Any], as_of: Any) -> list[Any]:
    """Return events available at ``as_of`` using only ``received_timestamp``."""
    cutoff = parse_utc(as_of, field="as_of")
    selected: list[Any] = []
    for event in events:
        received = parse_utc(_received_timestamp(event),
                             field="received_timestamp")
        if received <= cutoff:
            selected.append(event)
    return selected
