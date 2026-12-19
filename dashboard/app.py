"""Read-only Phase 0 dashboard for CrossEdge.

Run:  .venv/bin/streamlit run dashboard/app.py

Only SELECT queries are issued against local Parquet files. This app never
places orders, uses credentials, or writes to the data directory.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard.helpers import (  # noqa: E402
    DEFAULT_HOLDOUT, TABLES, parquet_ref, query, safe_days,
)

DATA = ROOT / "data"
PARSED = DATA / "parsed"

st.set_page_config(page_title="CrossEdge Phase 0", layout="wide")
st.title("CrossEdge — Phase 0 (read-only)")
st.caption("Paper research only. No orders, no keys, no data writes.")

days = safe_days(PARSED, DEFAULT_HOLDOUT)
if not days:
    st.warning("No parsed Parquet data found yet under data/parsed/.")
    st.stop()

selected = st.sidebar.multiselect("UTC dates", days, default=days)
if not selected:
    st.info("Select at least one date.")
    st.stop()

st.sidebar.markdown("---")
st.sidebar.caption("All figures below are SELECT queries over local Parquet.")


def ref(table: str) -> str:
    return parquet_ref(PARSED, table, selected)


row_counts = []
for table in TABLES:
    if ref(table) == "NULL":
        continue
    try:
        n = query(f"SELECT count(*) AS n FROM {ref(table)}")["n"][0]
    except Exception as exc:
        st.error(f"Could not read {table}: {exc}")
        continue
    row_counts.append({"table": table, "rows": int(n)})

st.subheader("Parsed rows by table")
st.dataframe(row_counts, use_container_width=True)

feas_ref = ref("feasibility")
if feas_ref != "NULL":
    st.subheader("$50 feasibility (logged, never gates recording)")
    st.dataframe(query(f"""
        SELECT received_ts, slug, price, min_order_size_shares,
               max_per_order_usdc, minimum_order_cost_usdc, feasible,
               recording_blocked
        FROM {feas_ref} ORDER BY received_ts DESC
    """), use_container_width=True)

market_ref = ref("markets")
if market_ref != "NULL":
    st.subheader("Verified market rules (SPEC §3)")
    st.dataframe(query(f"""
        SELECT slug, settlement_source, settlement_timestamp, equality_is_up,
               fee_rate, tick_size, min_order_size, simulation_eligible,
               exclude_reasons
        FROM {market_ref} ORDER BY received_ts DESC
    """), use_container_width=True)

book_ref = ref("book_updates")
if book_ref != "NULL":
    st.subheader("Book updates per minute")
    try:
        df = query(f"""
            SELECT CAST(received_ts AS TIMESTAMP) AS ts,
                   event_type, count(*) AS updates
            FROM {book_ref} GROUP BY 1, 2 ORDER BY 1
        """)
        if not df.empty:
            st.plotly_chart(px.line(df, x="ts", y="updates", color="event_type",
                                    title="Book update rate"), use_container_width=True)
    except Exception as exc:
        st.warning(f"Book chart unavailable: {exc}")

feed_ref = ref("price_feed")
if feed_ref != "NULL":
    st.subheader("Recorded Chainlink price feed")
    try:
        df = query(f"""
            SELECT CAST(source_ts AS TIMESTAMP) AS ts, asset, topic, value
            FROM {feed_ref} WHERE value IS NOT NULL ORDER BY ts
        """)
        if not df.empty:
            st.plotly_chart(px.line(df, x="ts", y="value", color="asset",
                                    title="Reference price (archived feed)"),
                            use_container_width=True)
    except Exception as exc:
        st.warning(f"Price chart unavailable: {exc}")

gaps_ref = ref("gaps")
if gaps_ref != "NULL":
    st.subheader("Explicit gap flags")
    st.dataframe(query(f"SELECT received_ts, source, detail FROM {gaps_ref}"),
                 use_container_width=True)

summary_path = DATA / "phase0_summary.json"
if summary_path.exists():
    with st.expander("Live recorder summary JSON"):
        st.json(json.loads(summary_path.read_text()))
