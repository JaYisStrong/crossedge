import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dashboard.helpers import TABLES, parquet_ref, query, safe_days
from recorder.storage import SCHEMAS


def test_safe_days_ignores_invalid_directories(tmp_path):
    parsed = tmp_path / "parsed"
    for name in ("2026-09-15", "bad-date"):
        d = parsed / name
        d.mkdir(parents=True)
        pq.write_table(pa.table({"received_ts": []}, schema=pa.schema([
            ("received_ts", pa.string())])), d / "book_updates.parquet")
    assert safe_days(parsed) == ["2026-09-15"]


def test_parquet_ref_uses_only_existing_valid_files(tmp_path):
    parsed = tmp_path / "parsed"
    d = parsed / "2026-09-15"
    d.mkdir(parents=True)
    pq.write_table(pa.table({"received_ts": []}, schema=pa.schema([
        ("received_ts", pa.string())])), d / "book_updates.parquet")
    ref = parquet_ref(parsed, "book_updates", ["2026-09-15", "2026-09-16"])
    assert "2026-09-15" in ref and "2026-09-16" not in ref
    assert parquet_ref(parsed, "trades", ["2026-09-15"]) == "NULL"
    with pytest.raises(ValueError):
        parquet_ref(parsed, "book_updates", ["../etc"])


def test_query_rejects_non_select():
    with pytest.raises(ValueError):
        query("DELETE FROM x")


def test_query_reads_parquet(tmp_path):
    path = tmp_path / "t.parquet"
    pq.write_table(pa.table({"x": [1, 2]}), path)
    df = query(f"SELECT sum(x) AS total FROM read_parquet('{path}')")
    assert df["total"][0] == 3


def test_all_dashboard_tables_have_schemas():
    for table in TABLES:
        assert table in SCHEMAS or table == "binance_trades"
