from __future__ import annotations

from datetime import datetime, timezone

import pytest

from crossedge_v2.availability import available_as_of, filter_available
from crossedge_v2.schema import CanonicalEvent
from crossedge_v2.timeutil import (
    TimestampError,
    format_utc,
    from_epoch_millis,
    parse_utc,
)


def test_parse_and_format_utc_normalizes_z_and_offsets():
    z = parse_utc("2026-12-19T10:00:00Z")
    offset = parse_utc("2026-12-19T12:00:00+02:00")

    assert z.tzinfo is timezone.utc
    assert offset == z
    assert format_utc(z) == "2026-12-19T10:00:00.000Z"
    assert format_utc(offset) == "2026-12-19T10:00:00.000Z"
    assert format_utc(datetime(2026, 12, 19, 10, 0, 0, 123456,
                               tzinfo=timezone.utc)) == \
        "2026-12-19T10:00:00.123Z"


@pytest.mark.parametrize("value", [
    "2026-12-19T10:00:00",          # naive, no UTC offset
    "2026-12-19 10:00:00",
    "not-a-timestamp",
    "",
    None,
    12345,
])
def test_parse_utc_rejects_naive_missing_or_invalid(value):
    with pytest.raises(TimestampError):
        parse_utc(value)


def test_epoch_millis_conversion_never_fabricates_missing_values():
    assert from_epoch_millis(None) is None
    assert from_epoch_millis("") is None
    assert from_epoch_millis(0) is None
    parsed = from_epoch_millis(1797678900123)
    assert parsed == datetime(2026, 12, 19, 11, 15, 0, 123000,
                             tzinfo=timezone.utc)
    assert from_epoch_millis("1797678900123") == parsed
    for bad in ("not-a-number", True, float("nan"), float("inf"), [], {}):
        with pytest.raises(TimestampError):
            from_epoch_millis(bad)


def test_availability_uses_received_timestamp_not_source_timestamp():
    source = parse_utc("2026-12-19T10:00:00.000Z")
    received = parse_utc("2026-12-19T10:00:02.000Z")
    ingestion = parse_utc("2026-12-19T10:00:02.010Z")
    event = CanonicalEvent(
        event_id="e1",
        source="binance",
        channel="trade",
        market_id=None,
        source_timestamp=source,
        received_timestamp=received,
        ingestion_timestamp=ingestion,
        payload={"p": "1.0"},
        data_quality_status="ok",
        quality_flags=(),
    )

    # The venue timestamp is old enough, but the event was not yet received.
    assert not available_as_of(event, "2026-12-19T10:00:01.000Z")
    assert available_as_of(event, "2026-12-19T10:00:02.000Z")
    row = event.to_row()
    assert not available_as_of(row, "2026-12-19T10:00:01.999Z")
    assert available_as_of(row, "2026-12-19T10:00:02.000Z")
    assert filter_available(
        [event, row], "2026-12-19T10:00:02.000Z") == [event, row]
    assert filter_available(
        [event], "2026-12-19T10:00:01.999Z") == []
