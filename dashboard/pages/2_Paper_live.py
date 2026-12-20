"""Read-only, auto-refreshing Streamlit view of paper-live observation.

The page opens the paper-live SQLite database with ``mode=ro`` and sets
``PRAGMA query_only=ON``.  It never writes to the database, Parquet, or JSONL
stream.  Run alongside the ANSI terminal view:

    .venv/bin/streamlit run dashboard/pages/2_Paper_live.py
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB = ROOT / "data" / "v2" / "paper_live.sqlite"
DEFAULT_STATUS = ROOT / "data" / "v2" / "paper_live_status.jsonl"
CONFIG = ROOT / "config" / "v2" / "paper_live.json"


def _paths() -> tuple[Path, Path]:
    db_path, status_path = DEFAULT_DB, DEFAULT_STATUS
    if CONFIG.is_file():
        payload = json.loads(CONFIG.read_text(encoding="utf-8"))
        raw_db = payload.get("sqlite_path")
        raw_status = payload.get("status_jsonl")
        if isinstance(raw_db, str):
            db_path = Path(raw_db)
            if not db_path.is_absolute():
                db_path = ROOT / db_path
        if isinstance(raw_status, str):
            status_path = Path(raw_status)
            if not status_path.is_absolute():
                status_path = ROOT / status_path
    return db_path, status_path


def _connect_ro(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only=ON")
    return connection


def _frame(connection: sqlite3.Connection, sql: str) -> pd.DataFrame:
    return pd.read_sql_query(sql, connection)


def _latest_detail(frame: pd.DataFrame, engine: str) -> dict:
    subset = frame[frame["engine"] == engine] if not frame.empty else frame
    if subset.empty:
        return {}
    raw = subset.iloc[0].get("detail_json")
    try:
        return json.loads(raw) if isinstance(raw, str) else {}
    except json.JSONDecodeError:
        return {}


def _tail_jsonl(path: Path, limit: int = 20) -> list[dict]:
    if not path.is_file():
        return []
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()[-limit:]
    out = []
    for line in lines:
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(item, dict):
            out.append(item)
    return out


st.set_page_config(page_title="CrossEdge paper-live", layout="wide")
st.title("CrossEdge paper-live observation")
st.caption(
    "100% paper-only, read-only dashboard. No orders, wallets, credentials, "
    "or authenticated endpoints. Public feeds only."
)

db_path, status_path = _paths()
if not db_path.is_file():
    st.warning(f"Paper-live database not found yet: {db_path}")
    st.info("Start the paper-live runner first, then this page will refresh.")
    st.stop()


@st.fragment(run_every="2s")
def live_tab() -> None:
    connection = _connect_ro(db_path)
    try:
        sessions = _frame(connection,
                          "SELECT * FROM live_sessions ORDER BY started_at DESC LIMIT 5")
        windows = _frame(connection,
                         "SELECT * FROM window_sessions ORDER BY updated_at DESC LIMIT 5")
        statuses = _frame(connection,
                          "SELECT * FROM status_events ORDER BY id DESC LIMIT 80")
        predictions = _frame(connection,
                             "SELECT * FROM predictions ORDER BY timestamp DESC LIMIT 40")
        fills = _frame(connection,
                       "SELECT * FROM fills ORDER BY fill_timestamp DESC LIMIT 40")
        markouts = _frame(connection,
                          "SELECT * FROM markouts ORDER BY recorded_at DESC LIMIT 60")
    finally:
        connection.close()

    st.subheader("Session and current window")
    left, right = st.columns(2)
    with left:
        st.dataframe(sessions, use_container_width=True, hide_index=True)
    with right:
        st.dataframe(windows, use_container_width=True, hide_index=True)

    st.subheader("Engine A vs Engine B")
    col_a, col_b = st.columns(2)
    for column, engine in ((col_a, "A"), (col_b, "B")):
        detail = _latest_detail(statuses, engine)
        with column:
            st.markdown(f"### Engine {engine}")
            if not detail:
                st.info("Waiting for a decision.")
                continue
            m1, m2, m3 = st.columns(3)
            m1.metric("Probability", f"{detail.get('probability_up')}")
            m2.metric("Fair value", f"{detail.get('fair_value')}")
            m3.metric("Exec edge", f"{detail.get('execution_adjusted_edge')}")
            st.write("Decision:", detail.get("action") or detail.get("decision") or "-")
            reasons = detail.get("reasons") or []
            st.write("NO_TRADE reasons:", ", ".join(str(x) for x in reasons) or "-")
            calibration = detail.get("calibration") or {}
            if calibration:
                c1, c2, c3 = st.columns(3)
                c1.metric("Cal source", str(calibration.get("source") or "live_warmup"))
                c2.metric("Bucket", str(calibration.get("bucket")))
                c3.metric(
                    "Frozen N / wins",
                    f"{calibration.get('frozen_observations', 0)} / "
                    f"{calibration.get('frozen_wins', 0)}",
                )
                st.caption(
                    "Wilson lower bound: "
                    f"{calibration.get('lower_bound')} | live bucket N / wins: "
                    f"{calibration.get('live_bucket_observations', 0)} / "
                    f"{calibration.get('live_bucket_wins', 0)}"
                )
            st.json(detail.get("gates") or {})

    st.subheader("Recent predictions")
    st.dataframe(predictions, use_container_width=True, hide_index=True)

    st.subheader("Paper fills and markouts")
    fill_col, mark_col = st.columns(2)
    with fill_col:
        st.dataframe(fills, use_container_width=True, hide_index=True)
    with mark_col:
        st.dataframe(markouts, use_container_width=True, hide_index=True)

    with st.expander("Latest JSONL status stream"):
        st.json(_tail_jsonl(status_path))


live_tab()
