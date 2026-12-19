import json
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from dashboard.helpers import load_window_data, safe_days
from recorder.storage import SCHEMAS


def iso(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat(timespec="milliseconds")


def write_table(path, schema_name, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = SCHEMAS[schema_name]
    cols = {name: [r.get(name) for r in rows] for name in schema.names}
    pq.write_table(pa.table(cols, schema=schema), path)


def test_load_window_data_reads_price_feed_and_book_states(tmp_path):
    date, epoch = "2026-09-15", 1789430400
    parsed = tmp_path / "parsed"
    feed_rows = [
        {"source_ts": iso(epoch), "received_ts": iso(epoch), "gap_flags": "",
         "topic": "crypto_prices_twap_sixty", "asset": "btc/usd",
         "value": 100.0, "raw_value": "100"},
        {"source_ts": iso(epoch), "received_ts": iso(epoch), "gap_flags": "",
         "topic": "crypto_prices_chainlink", "asset": "btc/usd",
         "value": 100.0, "raw_value": "100"},
        {"source_ts": iso(epoch + 300), "received_ts": iso(epoch + 300),
         "gap_flags": "", "topic": "crypto_prices_twap_sixty",
         "asset": "btc/usd", "value": 100.5, "raw_value": "100.5"},
    ]
    write_table(parsed / date / "price_feed.parquet", "price_feed", feed_rows)

    top1 = json.dumps([{"price": 0.49, "size": 10.0}])
    ask1 = json.dumps([{"price": 0.51, "size": 12.0}])
    top2 = json.dumps([{"price": 0.49, "size": 5.0}])
    book_rows = [
        {"source_ts": iso(epoch + 10), "received_ts": iso(epoch + 10),
         "gap_flags": "", "venue": "clob", "asset_id": "123",
         "event_type": "book_snapshot", "top_bids_json": top1,
         "top_asks_json": ask1, "best_bid": 0.49, "best_ask": 0.51},
        {"source_ts": iso(epoch + 20), "received_ts": iso(epoch + 20),
         "gap_flags": "", "venue": "clob", "asset_id": "123",
         "event_type": "book_snapshot", "top_bids_json": top2,
         "top_asks_json": ask1, "best_bid": 0.49, "best_ask": 0.51},
        {"source_ts": iso(epoch + 21), "received_ts": iso(epoch + 21),
         "gap_flags": "", "venue": "clob", "asset_id": "123",
         "event_type": "price_changes", "top_bids_json": top2,
         "top_asks_json": ask1, "best_bid": 0.49, "best_ask": 0.51},
    ]
    write_table(parsed / date / "book_updates.parquet", "book_updates", book_rows)

    out = load_window_data(date, epoch, parsed, up_token="123")
    assert out["K"] == 100.0
    assert out["final_twap"] == 100.5
    assert out["spot"] == [(epoch, 100.0)]
    assert [r["state"] for r in out["book"]] == ["verified", "degraded", "degraded"]
    assert out["book"][0]["tau"] == 290
    assert out["book"][0]["mid"] == 0.5


def test_safe_days_excludes_sealed_holdout(tmp_path):
    parsed = tmp_path / "parsed"
    for d in ("2026-09-15", "2026-09-16"):
        write_table(parsed / d / "book_updates.parquet", "book_updates", [])
    holdout = tmp_path / "holdout.json"
    holdout.write_text(json.dumps({"dates": ["2026-09-15"]}))
    assert safe_days(parsed, holdout) == ["2026-09-16"]
    assert safe_days(parsed, tmp_path / "missing.json") == ["2026-09-15", "2026-09-16"]
