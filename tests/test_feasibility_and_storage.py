import gzip
import json

import pyarrow.parquet as pq

from recorder.discovery import parse_market
from recorder.feasibility import capital_limits, evaluate_feasibility
from recorder.storage import ParquetWriter, RawWriter, SCHEMAS
from tests.test_discovery import event as market_event


def test_feasibility_does_not_block_recording():
    spec = parse_market(market_event())
    result = evaluate_feasibility(spec, price=0.5)
    assert result["max_per_order_usdc"] == 0.5
    assert result["minimum_order_cost_usdc"] == 2.5
    assert result["feasible"] is False
    assert result["recording_blocked"] is False


def test_feasible_when_minimum_order_is_small():
    spec = parse_market(market_event())
    spec.min_order_size = 1
    assert evaluate_feasibility(spec, price=0.4)["feasible"] is True


def test_capital_limits():
    limits = capital_limits()
    assert limits["max_per_order"] == 0.5
    assert limits["max_concurrent_exposure"] == 2.0
    assert limits["max_daily_loss"] == 1.0
    assert limits["max_weekly_drawdown"] == 2.5
    assert limits["leverage"] == 0.0


def test_raw_and_parquet_storage(tmp_path):
    raw = RawWriter(tmp_path / "raw")
    parsed = ParquetWriter(tmp_path / "parsed")
    received = "2026-09-15T01:23:45.000+00:00"
    path = raw.write("binance", "btcusdt@bookTicker", {"x": 1}, None, received, ["stall"])
    assert path.exists()
    raw.close()  # finalize the gzip stream before reading it back
    with gzip.open(path, "rt", encoding="utf-8") as f:
        line = json.loads(f.read().strip())
    assert line["received_ts"] == received and line["gap_flags"] == ["stall"]

    parsed.add("ticks", {"source_ts": None, "received_ts": received,
                         "gap_flags": "stall", "venue": "binance", "symbol": "BTCUSDT",
                         "bid": 60000.0, "ask": 60001.0,
                         "bid_size": 1.0, "ask_size": 2.0})
    written = parsed.flush()
    out = written["ticks"]
    table = pq.read_table(out)
    assert table.num_rows == 1
    assert table.schema.names == SCHEMAS["ticks"].names
    assert pq.ParquetFile(out).metadata.row_group(0).column(0).compression == "ZSTD"
