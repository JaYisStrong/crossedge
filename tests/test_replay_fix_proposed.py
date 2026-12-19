"""Proposed tests for the Phase 1 replay fix — NOT yet implemented.

These are marked xfail so the suite stays green. They encode the behaviour
that the diagnostic on 2026-09-19 suggests is needed for near-exact replay.
No replay code is changed by this file.
"""

from __future__ import annotations

import gzip
import json

import pytest

from ingest.book_replay import verify_replay


def _write(path, frames):
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for i, event in enumerate(frames):
            f.write(json.dumps({
                "recv_ts": 1789776000.0 + i,
                "conn_id": 1, "reconnect_n": 0, "frame_i": i,
                "raw": json.dumps(event),
            }) + "\n")


@pytest.mark.xfail(reason="proposed fix: apply complement-pair trade effects")
def test_complement_trade_decrements_both_tokens(tmp_path):
    yes_bid = {"price": "0.4", "size": "10"}
    no_ask = {"price": "0.6", "size": "10"}
    first = [
        {"market": "m", "asset_id": "YES", "timestamp": "1000",
         "bids": [yes_bid], "asks": []},
        {"market": "m", "asset_id": "NO", "timestamp": "1000",
         "bids": [], "asks": [no_ask]},
    ]
    trade = {"market": "m", "asset_id": "NO", "price": "0.6", "size": "5",
             "side": "BUY", "event_type": "last_trade_price", "timestamp": "1500"}
    second = [
        {"market": "m", "asset_id": "YES", "timestamp": "2000",
         "bids": [{"price": "0.4", "size": "5"}], "asks": []},
        {"market": "m", "asset_id": "NO", "timestamp": "2000",
         "bids": [], "asks": [{"price": "0.6", "size": "5"}]},
    ]
    path = tmp_path / "pair.jsonl.gz"
    _write(path, [first, trade, second])
    assert verify_replay(path)["all_matched"] is True


@pytest.mark.xfail(reason="proposed fix: order deltas by source_ts, not receive order")
def test_delta_after_snapshot_timestamp_is_deferred(tmp_path):
    snap1 = {"asset_id": "YES", "bids": [{"price": "0.5", "size": "10"}],
             "asks": [], "timestamp": "1000"}
    late = {"timestamp": "3000", "price_changes": [
        {"asset_id": "YES", "price": "0.5", "size": "7", "side": "BUY"}]}
    snap2 = {"asset_id": "YES", "bids": [{"price": "0.5", "size": "10"}],
             "asks": [], "timestamp": "2000"}
    path = tmp_path / "order.jsonl.gz"
    _write(path, [[snap1], late, [snap2]])
    assert verify_replay(path)["all_matched"] is True


@pytest.mark.xfail(reason="proposed fix: classify snapshot-only size changes explicitly")
def test_snapshot_only_change_is_classified_not_generic(tmp_path):
    snap1 = {"asset_id": "YES", "bids": [{"price": "0.5", "size": "10"}],
             "asks": [], "timestamp": "1000"}
    snap2 = {"asset_id": "YES", "bids": [{"price": "0.5", "size": "5"}],
             "asks": [], "timestamp": "2000"}
    path = tmp_path / "snapshot_only.jsonl.gz"
    _write(path, [[snap1], [snap2]])
    result = verify_replay(path)
    assert result["n_snapshot_only_changes"] == 1
