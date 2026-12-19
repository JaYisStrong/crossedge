from __future__ import annotations

import pytest

from crossedge_v2.normalize import (
    IgnoredMessage,
    ValidationError,
    detect_channel,
    normalize_message,
)
from crossedge_v2.schema import FLAG_OUT_OF_ORDER, FLAG_SOURCE_TS_MISSING
from crossedge_v2.timeutil import parse_utc


def test_binance_book_ticker_normalization_does_not_fabricate_source_ts():
    msg = {
        "stream": "btcusdt@bookTicker",
        "data": {"u": 400900217, "s": "BTCUSDT", "b": "100.0", "B": "2.5",
                 "a": "100.5", "A": "3.0"},
    }
    events = normalize_message("binance", msg)
    assert len(events) == 1
    event = events[0]
    assert event.source == "binance"
    assert event.channel == "book_ticker"
    assert event.source_timestamp is None
    assert event.dedupe_key and "400900217" in event.dedupe_key
    assert event.payload is msg


def test_binance_trade_normalization_uses_exchange_trade_timestamp():
    msg = {
        "stream": "btcusdt@trade",
        "data": {"e": "trade", "E": 1797678902500, "T": 1797678902123,
                 "s": "BTCUSDT", "t": 77, "p": "101.10", "q": "0.25",
                 "m": False},
    }
    event = normalize_message("binance", msg)[0]
    assert event.channel == "trade"
    assert event.source_timestamp == parse_utc("2026-12-19T11:15:02.123Z")
    assert "77" in event.dedupe_key


@pytest.mark.parametrize("msg", [
    {"stream": "btcusdt@trade", "data": {"p": "0", "q": "1", "T": 1}},
    {"stream": "btcusdt@trade", "data": {"p": "abc", "q": "1", "T": 1}},
    {"stream": "btcusdt@trade", "data": {"p": "1", "q": "0", "T": 1}},
    {"stream": "btcusdt@bookTicker",
     "data": {"b": "101", "B": "1", "a": "100", "A": "1", "u": 1}},
    {"stream": "btcusdt@trade", "data": {"p": "1", "q": "1", "T": "bad"}},
    {"stream": "unknown@stream", "data": {}},
    {"not": "a binance payload"},
])
def test_binance_invalid_payloads_are_rejected(msg):
    with pytest.raises(ValidationError):
        normalize_message("binance", msg)


def test_coinbase_ticker_normalization_and_control_messages():
    ticker = {
        "type": "ticker", "sequence": 12345, "product_id": "BTC-USD",
        "price": "100.20", "best_bid": "100.10", "best_ask": "100.30",
        "best_bid_size": "1.0", "best_ask_size": "2.0",
        "time": "2026-12-19T11:15:02.250000Z",
    }
    event = normalize_message("coinbase", ticker)[0]
    assert event.source == "coinbase"
    assert event.channel == "ticker"
    assert event.source_timestamp == parse_utc("2026-12-19T11:15:02.250Z")
    assert event.payload is ticker
    assert event.dedupe_key and "12345" in event.dedupe_key

    with pytest.raises(IgnoredMessage):
        normalize_message("coinbase", {"type": "subscriptions",
                                       "channels": ["ticker"]})
    for bad in (
        {"type": "ticker", "product_id": "BTC-USD", "price": "101",
         "best_bid": "102", "best_ask": "101", "time": "2026-12-19T11:15:02Z"},
        {"type": "ticker", "product_id": "", "price": "101",
         "best_bid": "100", "best_ask": "102"},
        {"type": "error", "message": "bad"},
    ):
        with pytest.raises(ValidationError):
            normalize_message("coinbase", bad)


def test_polymarket_snapshot_list_emits_one_event_per_snapshot():
    snapshot = [
        {"asset_id": "tok-up", "market": "0xabc",
         "bids": [{"price": "0.48", "size": "10"}],
         "asks": [{"price": "0.52", "size": "12"}],
         "timestamp": "1797678902123", "hash": "h1"},
        {"asset_id": "tok-down", "market": "0xabc",
         "bids": [{"price": "0.47", "size": "9"}],
         "asks": [{"price": "0.53", "size": "11"}],
         "timestamp": "1797678902124"},
    ]
    events = normalize_message("polymarket", snapshot)
    assert len(events) == 2
    assert all(e.source == "polymarket" for e in events)
    assert all(e.channel == "book_snapshot" for e in events)
    assert [e.market_id for e in events] == ["0xabc", "0xabc"]
    assert events[0].source_timestamp == \
        parse_utc("2026-12-19T11:15:02.123Z")
    assert events[0].dedupe_key == "snapshot:h1"
    assert detect_channel("polymarket", snapshot) == "polymarket_book_snapshot"


def test_polymarket_price_changes_trade_and_tick_size_normalization():
    price_change = {
        "event_type": "price_change", "market": "0xabc", "timestamp": 1797678902123,
        "price_changes": [{"asset_id": "tok-up", "price": "0.49", "size": "5",
                           "side": "BUY"}],
    }
    event = normalize_message("polymarket", price_change)[0]
    assert event.channel == "price_changes"
    assert event.market_id == "0xabc"
    assert event.source_timestamp == parse_utc("2026-12-19T11:15:02.123Z")

    trade = {"event_type": "last_trade_price", "market": "0xabc",
             "asset_id": "tok-up", "price": "0.50", "size": "3",
             "side": "SELL", "timestamp": "1797678902200"}
    trade_event = normalize_message("polymarket", trade)[0]
    assert trade_event.channel == "trade"
    assert trade_event.source_timestamp == parse_utc("2026-12-19T11:15:02.200Z")

    tick = {"event_type": "tick_size_change", "market": "0xabc",
            "asset_id": "tok-up", "old_tick_size": "0.01",
            "new_tick_size": "0.001", "timestamp": "1797678902300"}
    assert normalize_message("polymarket", tick)[0].channel == "tick_size_change"

    for bad in (
        [],
        {"event_type": "last_trade_price", "market": "0xabc",
         "asset_id": "tok-up", "price": "1.2", "size": "3"},
        {"price_changes": [{"asset_id": "x", "price": "0.5", "size": "1",
                            "side": "HOLD"}], "market": "0xabc"},
        {"event_type": "unknown", "market": "0xabc"},
    ):
        with pytest.raises(ValidationError):
            normalize_message("polymarket", bad)


def test_chainlink_rtds_frame_normalization():
    outer = {
        "recv_ts": 1789430400.1823597,
        "raw": (
            '{"payload":{"symbol":"btc/usd","timestamp":1789430398000,'
            '"value":78193.5},"timestamp":1789430399550,'
            '"topic":"crypto_prices_chainlink","type":"update"}'
        ),
    }
    event = normalize_message("chainlink", outer)[0]
    assert event.source == "chainlink"
    assert event.channel == "chainlink_btc_usd"
    assert event.source_timestamp == parse_utc("2026-09-14T23:59:58.000Z")
    assert event.payload["topic"] == "crypto_prices_chainlink"
    assert detect_channel("chainlink", outer) == "chainlink_chainlink_btc_usd"

    twap_outer = {
        "raw": '{"payload":{"symbol":"btc/usd","timestamp":1789430398000,'
               '"value":78174.4,"window_s":60},"topic":"crypto_prices_twap_sixty",'
               '"type":"update"}'
    }
    assert normalize_message("chainlink", twap_outer)[0].channel == \
        "chainlink_twap60"

    bad_value = {"raw": '{"payload":{"symbol":"btc/usd","timestamp":1789430398000,'
                        '"value":null},"topic":"crypto_prices_chainlink"}'}
    unknown_topic = {"raw": '{"payload":{"value":1},"topic":"unknown_topic"}'}
    with pytest.raises(ValidationError):
        normalize_message("chainlink", bad_value)
    with pytest.raises(ValidationError):
        normalize_message("chainlink", unknown_topic)
    with pytest.raises(ValidationError):
        normalize_message("unknown_source", {})


def test_flags_constants_are_stable():
    assert FLAG_SOURCE_TS_MISSING == "source_timestamp_missing"
    assert FLAG_OUT_OF_ORDER == "out_of_order_source_timestamp"
