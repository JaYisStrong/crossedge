import gzip
import io
import json
import zipfile
from datetime import datetime, timezone

import pyarrow.parquet as pq

import ingest.sources as sources
from ingest.convert import convert_day
from ingest.holdout import load_holdout


def test_parse_coverage_table():
    text = """
| Date | BTC book coverage | Notes |
| --- | --- | --- |
| [2026-09-15](https://example.com/coverage.png) | 99.8 / 100 | clean |
| [2026-11-01](https://example.com/coverage.png) | 62 / 100 | partial |
"""
    parsed = sources.parse_coverage_table(text)
    assert parsed["2026-09-15"] == "99.8 / 100 | clean"
    assert parsed["2026-11-01"] == "62 / 100 | partial"


def test_plan_day_prints_sizes_and_coverage_and_builds_paths(tmp_path, monkeypatch, capsys):
    date = "2026-09-15"
    fake_manifest = {"days": {date: {"files": {
        "BTC_clob": {"path": f"data/{date}/BTC_clob.jsonl.gz", "bytes": 1234,
                     "lines": 100, "missing_minutes": []},
        "BTC_rtds": {"path": f"data/{date}/BTC_rtds.jsonl.gz", "bytes": 56,
                     "lines": 20, "missing_minutes": [[1, 2]]},
    }}}}

    monkeypatch.setattr(sources, "hf_manifest", lambda: fake_manifest)
    monkeypatch.setattr(sources, "hf_coverage", lambda d: "99% clean")
    monkeypatch.setattr(sources, "binance_size", lambda d: 789)

    files = sources.plan_day(date, tmp_path)
    out = capsys.readouterr().out
    assert "coverage: 99% clean" in out
    assert "1,234 bytes" in out and "789 bytes" in out
    assert [f.name for f in files] == [
        f"data/{date}/BTC_clob.jsonl.gz", f"data/{date}/BTC_rtds.jsonl.gz",
        f"binance/{date}"]
    assert files[0].destination == tmp_path / date / "BTC_clob.jsonl.gz"


def test_already_complete_and_size_verification(tmp_path):
    dest = tmp_path / "BTC_clob.jsonl.gz"
    dest.write_bytes(b"x" * 10)
    assert sources.RemoteFile("n", 10, dest).already_complete()
    assert not sources.RemoteFile("n", 11, dest).already_complete()


def test_convert_day_writes_parquet_and_deletes_raw(tmp_path):
    date = "2026-09-15"
    raw = tmp_path / "raw" / date
    parsed = tmp_path / "parsed"
    raw.mkdir(parents=True)
    snap = {"asset_id": "yes", "timestamp": "1000",
            "bids": [{"price": "0.5", "size": "10"}],
            "asks": [{"price": "0.51", "size": "8"}]}
    change = {"price_changes": [{"asset_id": "yes", "price": "0.5", "size": "12",
                                "side": "BUY"}], "timestamp": "2000"}
    with gzip.open(raw / "BTC_clob.jsonl.gz", "wt") as f:
        f.write(json.dumps({"message": [snap], "received_at": "2026-09-15T00:00:00Z"}) + "\n")
        f.write(json.dumps({"message": change, "received_at": "2026-09-15T00:00:01Z"}) + "\n")
    rtds = {"topic": "crypto_prices_twap_sixty",
            "payload": {"symbol": "btc/usd", "value": 60000.0}, "timestamp": "1000"}
    with gzip.open(raw / "BTC_rtds.jsonl.gz", "wt") as f:
        f.write(json.dumps({"message": rtds, "received_at": "2026-09-15T00:00:00Z"}) + "\n")

    # Binance aggTrades CSVs are headerless; timestamp is microseconds.
    csv_bytes = (
        "1,60000.0,0.01,1,1,1790000000000000,True,True\n"
    ).encode()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("aggTrades.csv", csv_bytes)
    (raw / f"BTCUSDT-aggTrades-{date}.zip").write_bytes(buf.getvalue())

    result = convert_day(date, tmp_path / "raw", parsed, delete_raw=True)
    assert result["rows"]["book_updates"] == 2
    assert result["rows"]["price_feed"] == 1
    assert result["rows"]["binance_trades"] == 1
    assert not any(p.exists() for p in (raw / "BTC_clob.jsonl.gz",
                                        raw / "BTC_rtds.jsonl.gz",
                                        raw / f"BTCUSDT-aggTrades-{date}.zip"))
    book_table = pq.read_table(result["written"]["book_updates"])
    assert book_table.num_rows == 2
    bin_table = pq.read_table(result["written"]["binance_trades"])
    assert bin_table.column("gap_flags")[0].as_py() == "archival_receive_ts_unknown"


def test_real_holdout_refuses_downloader_dates():
    holdout = load_holdout("config/holdout.json")
    try:
        holdout.check("2026-11-15")
    except PermissionError:
        return
    raise AssertionError("holdout date was not refused")
