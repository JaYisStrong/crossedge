from ingest.book_replay import verify_replay
from recorder.book import BookState, compare_books, replay

SNAP1 = {
    "asset_id": "yes", "timestamp": "1000",
    "bids": [{"price": "0.50", "size": "10"}, {"price": "0.49", "size": "5"}],
    "asks": [{"price": "0.51", "size": "8"}],
}
SNAP2 = {
    "asset_id": "yes", "timestamp": "2000",
    "bids": [{"price": "0.50", "size": "12"}, {"price": "0.49", "size": "5"},
             {"price": "0.48", "size": "3"}],
    "asks": [{"price": "0.52", "size": "4"}],
}
CHANGES = [
    {"asset_id": "yes", "price": "0.50", "size": "12", "side": "BUY"},
    {"asset_id": "yes", "price": "0.48", "size": "3", "side": "BUY"},
    {"asset_id": "yes", "price": "0.51", "size": "0", "side": "SELL"},
    {"asset_id": "yes", "price": "0.52", "size": "4", "side": "SELL"},
]


def test_replay_reproduces_next_snapshot():
    got = replay(SNAP1, CHANGES)
    result = compare_books(got, SNAP2)
    assert result["matches"], result["differences"]
    assert got.best_bid == 0.50
    assert got.best_ask == 0.52


def test_mismatch_is_reported_not_hidden():
    bad = dict(SNAP2)
    bad["bids"] = [{"price": "0.50", "size": "99"}]
    result = compare_books(replay(SNAP1, CHANGES), bad)
    assert not result["matches"]
    assert any(d["price"] == 0.50 for d in result["differences"])


def test_verify_replay_over_recorded_frames(tmp_path):
    import gzip
    import json
    path = tmp_path / "BTC_clob.jsonl.gz"
    frames = [
        {"message": [SNAP1], "received_at": "2026-09-15T00:00:00.000+00:00"},
        {"message": {"price_changes": CHANGES},
         "received_at": "2026-09-15T00:00:01.000+00:00"},
        {"message": [SNAP2], "received_at": "2026-09-15T00:00:02.000+00:00"},
    ]
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for frame in frames:
            f.write(json.dumps(frame) + "\n")
    out = verify_replay(path)
    assert out["n_checks"] == 1
    assert out["all_matched"]


def test_real_collector_frame_format(tmp_path):
    """polydata5 wraps each venue frame as a JSON string in `raw` + recv_ts."""
    import gzip
    import json
    path = tmp_path / "BTC_clob.jsonl.gz"
    frames = [
        {"recv_ts": 1789776000.0, "raw": json.dumps([SNAP1])},
        {"recv_ts": 1789776001.0, "raw": json.dumps({"price_changes": CHANGES})},
        {"recv_ts": 1789776002.0, "raw": json.dumps([SNAP2])},
    ]
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for frame in frames:
            f.write(json.dumps(frame) + "\n")
    out = verify_replay(path)
    assert out["n_checks"] == 1 and out["all_matched"]


def test_checkpoint_across_collector_gap_is_skipped(tmp_path):
    import gzip
    import json
    snap_a = {"asset_id": "yes", "bids": [{"price": "0.5", "size": "10"}],
              "asks": [{"price": "0.51", "size": "8"}]}
    snap_b = {"asset_id": "yes", "bids": [{"price": "0.5", "size": "99"}],
              "asks": [{"price": "0.51", "size": "8"}]}
    snap_c = {"asset_id": "yes", "bids": [{"price": "0.5", "size": "7"}],
              "asks": [{"price": "0.51", "size": "8"}]}
    frames = [
        {"recv_ts": 1.0, "conn_id": 1, "frame_i": 0, "raw": json.dumps([snap_a])},
        {"recv_ts": 2.0, "conn_id": 1, "frame_i": 1,
         "raw": json.dumps({"price_changes": [
             {"asset_id": "yes", "price": "0.5", "size": "10", "side": "BUY"}]})},
        {"recv_ts": 3.0, "conn_id": 1, "frame_i": 9, "raw": json.dumps({"other": 1})},
        # snap_b differs from replay but must be skipped because of the gap
        {"recv_ts": 4.0, "conn_id": 1, "frame_i": 10, "raw": json.dumps([snap_b])},
        {"recv_ts": 5.0, "conn_id": 1, "frame_i": 11,
         "raw": json.dumps({"price_changes": [
             {"asset_id": "yes", "price": "0.5", "size": "7", "side": "BUY"}]})},
        {"recv_ts": 6.0, "conn_id": 1, "frame_i": 12, "raw": json.dumps([snap_c])},
    ]
    path = tmp_path / "gap.jsonl.gz"
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for frame in frames:
            f.write(json.dumps(frame) + "\n")
    out = verify_replay(path)
    assert out["n_gaps"] == 1
    assert out["n_checks"] == 1 and out["all_matched"]


def test_top_levels_are_top_n():
    book = BookState()
    book.apply_snapshot(SNAP2)
    top = book.top_levels(2)
    assert top["bids"] == [{"price": 0.50, "size": 12.0}, {"price": 0.49, "size": 5.0}]
