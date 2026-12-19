from __future__ import annotations

import gzip
import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from crossedge_v2.holdout import HoldoutGuard
from crossedge_v2.replay import (
    ReplayBookState,
    ReplayError,
    audit_archive_availability,
    filter_available_as_of,
    iter_clob_messages,
    iter_raw_envelopes,
    iter_rtds_observations,
)
from crossedge_v2.storage import storage_paths
from crossedge_v2.timeutil import format_utc, parse_utc


def _guard(tmp_path: Path) -> HoldoutGuard:
    path = tmp_path / "holdout.json"
    path.write_text(json.dumps({
        "dataset": "test", "holdout_start": "2026-11-01",
        "holdout_end": "2026-11-03",
        "dates": ["2026-11-01", "2026-11-02", "2026-11-03"],
    }), encoding="utf-8")
    return HoldoutGuard.load(path)


def _write_archive(paths, date, coin, lines, *, verified=True,
                   manifest_lines=None, bytes_override=None):
    directory = paths.archives / "polydata5" / date
    directory.mkdir(parents=True, exist_ok=True)
    data = "".join(json.dumps(x) + "\n" for x in lines).encode("utf-8")
    archive_path = directory / f"{coin}.jsonl.gz"
    archive_path.write_bytes(gzip.compress(data))
    stat = archive_path.stat()
    entry = {
        "coin": coin, "bytes": bytes_override if bytes_override is not None else stat.st_size,
        "lines": manifest_lines if manifest_lines is not None else len(lines),
        "sha256": hashlib.sha256(archive_path.read_bytes()).hexdigest(),
        "source_dataset": "polydata5/polymarket-updown-5m-ws",
        "source_path": f"data/{date}/{coin}.jsonl.gz",
        "source_url": f"https://huggingface.co/datasets/polydata5/polymarket-updown-5m-ws/blob/main/data/{date}/{coin}.jsonl.gz",
        "retrieved_at": "2026-12-19T12:00:00.000Z",
        "verified": verified,
    }
    manifest_path = directory / "archive_manifest.json"
    manifest = {
        "archive": "polydata5",
        "dataset": "polydata5/polymarket-updown-5m-ws",
        "date": date, "files": {}, "schema_version": 1,
        "updated_at": "2026-12-19T12:00:00.000Z",
    }
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
    manifest["files"][coin] = entry
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return archive_path


def test_archive_audit_marks_missing_rtds_excluded_while_clob_stays_active(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    _write_archive(paths, "2026-09-15", "BTC_clob", [{"event": "connect"}])
    _write_archive(paths, "2026-09-15", "BTC_rtds", [{"event": "connect"}])
    _write_archive(paths, "2026-11-28", "BTC_clob", [{"event": "connect"}])

    audit = audit_archive_availability(
        paths, guard, ["2026-09-15", "2026-11-28"],
        generated_at=parse_utc("2026-12-19T13:00:00Z"),
    )
    payload = audit.to_dict()
    assert payload["schema_version"] == 1
    assert payload["generated_at"] == "2026-12-19T13:00:00.000Z"
    assert audit.excluded_from_rtds_dependent_checks == ("2026-11-28",)
    assert audit.clob_active_dates == ("2026-09-15", "2026-11-28")
    by_date = {d.date: d for d in audit.dates}
    first = by_date["2026-09-15"]
    assert first.clob.available and first.clob.verified
    assert first.rtds.available and first.rtds.verified
    assert first.rtds.rtds_dependent_checks_eligible is True
    assert first.clob_archive_active and first.rtds_archive_active
    assert first.excluded_from_rtds_checks is False
    second = by_date["2026-11-28"]
    assert second.clob.available and second.clob_archive_active is True
    assert second.rtds.available is False
    assert "missing_from_manifest" in second.rtds.reasons
    assert second.rtds_dependent_checks_eligible is False
    assert second.excluded_from_rtds_checks is True
    assert "rtds_dependent" in second.excluded_checks
    assert "clob_replay" not in second.excluded_checks
    # JSON serialisable and no network/auth calls are used anywhere here.
    json.dumps(payload)


def test_archive_audit_flags_unverified_or_tampered_manifest_and_refuses_holdout(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    _write_archive(paths, "2026-09-15", "BTC_clob", [{"event": "connect"}],
                   bytes_override=123)
    _write_archive(paths, "2026-09-15", "BTC_rtds", [{"event": "connect"}],
                   verified=False)
    audit = audit_archive_availability(paths, guard, ["2026-09-15"])
    day = audit.dates[0]
    assert day.clob.available is False and "size_mismatch" in day.clob.reasons
    assert day.rtds.available is False and "manifest_not_verified" in day.rtds.reasons
    assert day.clob_archive_active is False and day.rtds_archive_active is False
    assert day.excluded_from_rtds_checks is True

    missing_dir = paths.archives / "polydata5" / "2026-11-02"
    with pytest.raises(PermissionError):
        audit_archive_availability(paths, guard, ["2026-11-02"])
    assert not missing_dir.exists()
    with pytest.raises(PermissionError):
        audit_archive_availability(paths, guard, ["2026-11-28", "2026-11-01"])


def _clob_line(recv_ts, raw):
    return {
        "recv_ts": recv_ts, "recv_mono": 1.0, "hour_start": 1,
        "frame_i": 1, "frame_scope": "BTC_clob", "conn_id": 1,
        "conn_i": 1, "reconnect_n": 0,
        "raw": raw if isinstance(raw, str) else json.dumps(raw),
    }


def _rtds_line(recv_ts, raw):
    return {
        "recv_ts": recv_ts, "recv_mono": 1.0, "hour_start": 1,
        "frame_i": 1, "frame_scope": "BTC_rtds", "conn_id": 1,
        "conn_i": 1, "reconnect_n": 0, "raw": json.dumps(raw),
    }


def test_raw_envelope_and_clob_replay_foundation_with_control_and_list_frames(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    base = 1789430400.0
    snapshot = {
        "event_type": "book", "asset_id": "tokA", "market": "m1",
        "timestamp": str(int((base + 1) * 1000)),
        "bids": [{"price": "0.48", "size": "10"}],
        "asks": [{"price": "0.52", "size": "5"}], "hash": "h1",
    }
    change = {
        "event_type": "price_change", "market": "m1",
        "timestamp": str(int((base + 2) * 1000)),
        "price_changes": [
            {"asset_id": "tokA", "side": "BUY", "price": "0.48", "size": "12"},
            {"asset_id": "tokA", "side": "SELL", "price": "0.52", "size": "0"},
            {"asset_id": "tokA", "side": "BUY", "price": "0.50", "size": "3"},
        ],
    }
    trade = {
        "event_type": "last_trade_price", "asset_id": "tokA",
        "timestamp": str(int((base + 3) * 1000)), "price": "0.49", "size": "2",
    }
    second_list = [
        {"event_type": "book", "asset_id": "tokB", "market": "m2",
         "timestamp": str(int((base + 4) * 1000)),
         "bids": [{"price": "0.40", "size": "1"}], "asks": []},
        {"event_type": "book", "asset_id": "tokC", "market": "m3",
         "timestamp": str(int((base + 5) * 1000)),
         "bids": [], "asks": [{"price": "0.60", "size": "2"}]},
    ]
    lines = [
        {"recv_ts": base, "event": "connect", "frame_i": 1, "conn_id": 1},
        _clob_line(base + 1.1, snapshot),
        _clob_line(base + 2.2, change),
        _clob_line(base + 3.3, trade),
        _clob_line(base + 4.4, second_list),
    ]
    path = _write_archive(paths, "2026-09-15", "BTC_clob", lines)

    envelopes = list(iter_raw_envelopes(path, guard, "2026-09-15"))
    assert len(envelopes) == 5
    assert envelopes[0].event == "connect" and envelopes[0].raw is None
    assert envelopes[1].received_timestamp == datetime.fromtimestamp(base + 1.1, tz=timezone.utc)
    assert envelopes[1].line_number == 2
    assert envelopes[1].raw["asset_id"] == "tokA"

    messages = list(iter_clob_messages(path, guard, "2026-09-15"))
    assert [m.event_type for m in messages] == [
        "book", "price_change", "last_trade_price", "book", "book"
    ]
    assert messages[0].received_timestamp == datetime.fromtimestamp(base + 1.1, tz=timezone.utc)
    assert messages[0].message_timestamp == parse_utc("2026-09-15T00:00:01Z")
    assert messages[3].payload["asset_id"] == "tokB"
    assert messages[4].payload["asset_id"] == "tokC"

    books = ReplayBookState()
    for message in messages:
        books.apply(message)
    assert books.best_bid("tokA") == 0.50
    assert books.best_ask("tokA") is None
    levels = books.levels("tokA")
    assert levels["bids"] == {0.50: 3.0, 0.48: 12.0}
    assert levels["asks"] == {}
    assert books.best_bid("tokB") == 0.40 and books.best_ask("tokC") == 0.60

    with pytest.raises(PermissionError):
        list(iter_raw_envelopes(path, guard, "2026-11-02"))
    with pytest.raises(PermissionError):
        list(iter_clob_messages(path, guard, "2026-11-01"))


def test_rtds_replay_maps_chainlink_channels_and_separates_source_receive_times(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    base = 1789430400.0
    payload = lambda value, ts_ms, window=None: {
        "full_accuracy_value": str(int(value * 1e18)),
        "symbol": "btc/usd", "timestamp": ts_ms, "value": value,
        **({"window_s": window} if window is not None else {}),
    }
    raw_chainlink = {
        "connection_id": "c", "type": "update", "topic": "crypto_prices_chainlink",
        "timestamp": int((base - 1) * 1000),
        "payload": payload(100.5, int((base - 2) * 1000)),
    }
    raw_twap60 = {
        "connection_id": "c", "type": "update", "topic": "crypto_prices_twap_sixty",
        "timestamp": int((base - 0.5) * 1000),
        "payload": payload(100.4, int((base - 1.5) * 1000), 60),
    }
    raw_twap30 = {
        "connection_id": "c", "type": "update", "topic": "crypto_prices_twap_thirty",
        "timestamp": int((base + 0.1) * 1000),
        "payload": payload(100.3, int((base - 0.8) * 1000), 30),
    }
    lines = [
        {"recv_ts": base - 1, "event": "connect", "frame_i": 0, "conn_id": 1},
        _rtds_line(base + 0.1, raw_chainlink),
        _rtds_line(base + 0.2, {"message": "Too Many Requests"}),
        _rtds_line(base + 0.3, raw_twap60),
        _rtds_line(base + 0.4, {
            "topic": "crypto_prices_twap_sixty", "type": "subscribe",
            "timestamp": int(base * 1000), "payload": {"data": []},
        }),
        _rtds_line(base + 0.5, raw_twap30),
    ]
    path = _write_archive(paths, "2026-09-15", "BTC_rtds", lines)
    obs = list(iter_rtds_observations(path, guard, "2026-09-15"))
    assert len(obs) == 3
    assert [o.channel for o in obs] == [
        "chainlink_btc_usd", "chainlink_twap60", "chainlink_twap30"
    ]
    assert obs[0].value == 100.5 and obs[0].symbol == "btc/usd"
    assert obs[0].payload_timestamp == datetime.fromtimestamp(base - 2.0, tz=timezone.utc)
    assert obs[0].message_timestamp == datetime.fromtimestamp(base - 1.0, tz=timezone.utc)
    assert obs[0].received_timestamp == datetime.fromtimestamp(base + 0.1, tz=timezone.utc)
    assert obs[0].received_timestamp > obs[0].payload_timestamp
    assert obs[1].payload_timestamp < obs[1].message_timestamp
    only60 = list(iter_rtds_observations(
        path, guard, "2026-09-15", channels={"chainlink_twap60"}
    ))
    assert len(only60) == 1 and only60[0].topic == "crypto_prices_twap_sixty"

    cutoff = datetime.fromtimestamp(base + 0.25, tz=timezone.utc)
    available = filter_available_as_of(obs, cutoff)
    assert len(available) == 1 and available[0].value == 100.5
    with pytest.raises(ValueError):
        filter_available_as_of(obs, "not-a-timestamp")
    with pytest.raises(PermissionError):
        list(iter_rtds_observations(path, guard, "2026-11-03"))


def test_replay_rejects_malformed_rtds_update_and_invalid_clob_side(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    base = 1789430400.0
    bad_rtds = _rtds_line(base + 0.1, {
        "type": "update", "topic": "crypto_prices_chainlink",
        "timestamp": int(base * 1000),
        "payload": {"symbol": "btc/usd", "timestamp": int(base * 1000)},
    })
    bad_path = _write_archive(paths, "2026-09-15", "BTC_rtds", [bad_rtds])
    with pytest.raises(ReplayError):
        list(iter_rtds_observations(bad_path, guard, "2026-09-15"))

    # ReplayBookState must fail closed on malformed delta sides.
    from crossedge_v2.replay import ClobReplayMessage
    msg = ClobReplayMessage(
        line_number=1,
        received_timestamp=datetime.fromtimestamp(base, tz=timezone.utc),
        event_type="price_change",
        payload={"price_changes": [{
            "asset_id": "tokA", "side": "BOTH", "price": "0.5", "size": "1",
        }]},
        message_timestamp=None,
    )
    with pytest.raises(ReplayError):
        ReplayBookState().apply(msg)


def test_raw_envelope_range_skips_without_parsing_outside_and_stays_causal(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    base = 1789430400.0
    lines = [
        _clob_line(base + 1.0, {"event_type": "book", "asset_id": "a",
                                "bids": [], "asks": []}),
        _clob_line(base + 2.0, {"event_type": "book", "asset_id": "b",
                                "bids": [], "asks": []}),
        _clob_line(base + 3.0, {"event_type": "book", "asset_id": "c",
                                "bids": [], "asks": []}),
        _clob_line(base + 4.0, {"event_type": "book", "asset_id": "d",
                                "bids": [], "asks": []}),
    ]
    path = _write_archive(paths, "2026-09-15", "BTC_clob", lines)
    start = datetime.fromtimestamp(base + 2.0, tz=timezone.utc)
    end = datetime.fromtimestamp(base + 4.0, tz=timezone.utc)
    selected = list(iter_raw_envelopes(
        path, guard, "2026-09-15", start_timestamp=start, end_timestamp=end
    ))
    assert [item.line_number for item in selected] == [2, 3]
    assert [item.raw["asset_id"] for item in selected] == ["b", "c"]
    # The holdout guard is checked before the path is opened.
    with pytest.raises(PermissionError):
        list(iter_raw_envelopes(
            path, guard, "2026-11-02", start_timestamp=start, end_timestamp=end
        ))


def test_book_state_applies_tick_size_change_without_treating_it_as_depth(tmp_path):
    guard = _guard(tmp_path)
    paths = storage_paths(tmp_path / "v2")
    base = 1789430400.0
    tick = {
        "event_type": "tick_size_change", "asset_id": "tokA", "market": "m1",
        "old_tick_size": "0.01", "new_tick_size": "0.001",
        "timestamp": str(int((base + 1) * 1000)),
    }
    path = _write_archive(paths, "2026-09-15", "BTC_clob", [
        _clob_line(base + 1.0, tick),
    ])
    books = ReplayBookState()
    for message in iter_clob_messages(path, guard, "2026-09-15"):
        books.apply(message)
    assert books.tick_size("tokA") == pytest.approx(0.001)
    assert books.levels("tokA") == {"bids": {}, "asks": {}}
