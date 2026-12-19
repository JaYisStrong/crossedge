"""Window replay page — read-only, local Parquet only.

Run from any directory:
    .venv/bin/streamlit run dashboard/app.py
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import httpx
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from analysis.twap_model import twap_probability  # noqa: E402
from dashboard.helpers import (  # noqa: E402
    DEFAULT_HOLDOUT, load_window_data, safe_days, window_epochs,
)

C = 1.62
PARSED = ROOT / "data" / "parsed"

st.set_page_config(page_title="CrossEdge — Window replay", layout="wide")
st.title("Window replay")
st.caption("Read-only. Local Parquet and public Gamma metadata only; no orders, keys, or writes.")
days = safe_days(PARSED, DEFAULT_HOLDOUT)
if not days:
    st.warning("No training dates with parsed data are available.")
    st.stop()

date = st.sidebar.selectbox("Training date (UTC)", days)
epochs = window_epochs(date)
labels = [f"window {e} — {pd.to_datetime(e, unit='s', utc=True).strftime('%H:%M')}Z"
          for e in epochs]
choice = st.sidebar.selectbox("5-minute window", list(range(len(epochs))),
                              format_func=lambda i: labels[i])
epoch = epochs[choice]


@st.cache_data(ttl=300, show_spinner=False)
def window_meta(slug: str):
    try:
        ev = httpx.get("https://gamma-api.polymarket.com/events",
                       params={"slug": slug, "limit": 1}, timeout=10).json()
        m = ev[0]["markets"][0]
        ids = json.loads(m["clobTokenIds"])
        outs = json.loads(m["outcomes"])
        up = next(str(t) for t, o in zip(ids, outs) if o.lower() in ("up", "yes"))
        prices = json.loads(m["outcomePrices"])
        outcome = "Up" if float(prices[0]) == 1 else "Down"
        return {"up": up, "outcome": outcome}
    except Exception:
        return {}


meta = window_meta(f"btc-updown-5m-{epoch}")
data = load_window_data(date, epoch, PARSED, up_token=meta.get("up"))
end = data["end"]
K = data["K"]


def step_hold(spot, a, b):
    if not spot or b <= a:
        return None
    before = [p for t, p in spot if t <= a]
    if not before:
        return None
    price = before[-1]
    integral = 0.0
    last = a
    for t, p in spot:
        if a < t <= b:
            integral += price * (t - last)
            last, price = t, p
    integral += price * (b - last)
    return integral / (b - a)


def sigma_trailing(spot, t, lookback=300):
    rets, dts = [], []
    for (t0, p0), (t1, p1) in zip(spot, spot[1:]):
        if t1 <= t and t0 >= t - lookback and p0 > 0 and p1 > 0:
            rets.append(math.log(p1 / p0))
            dts.append(t1 - t0)
    return math.sqrt(sum(r * r for r in rets) / sum(dts)) if dts and sum(dts) > 0 else None


model_rows = []
for row in data["book"]:
    tau = row["tau"]
    if tau <= 0 or row["mid"] is None or K is None:
        continue
    spot = data["spot"]
    before = [p for t, p in spot if t <= row["t"]]
    if not before:
        continue
    S_t = before[-1]
    sigma = sigma_trailing(spot, row["t"])
    if sigma is None:
        continue
    if tau > 60:
        A_obs = None
    else:
        A_obs = step_hold(spot, end - 60, row["t"])
        if A_obs is None:
            continue
    p = twap_probability(spot=S_t, start_twap=K, sigma=sigma * C, tau=tau,
                         observed_twap=A_obs)
    model_rows.append({"tau": tau, "model": p, "market": row["mid"]})

st.subheader("Outcome")
c1, c2, c3 = st.columns(3)
c1.metric("Resolved outcome", meta.get("outcome", "unavailable"))
c2.metric("Start TWAP K", "n/a" if K is None else f"{K:,.2f}")
c3.metric("Final recorded TWAP",
          "n/a" if data["final_twap"] is None else f"{data['final_twap']:,.2f}")

st.subheader("1. Chainlink spot, 60s TWAP, and start reference K")
fig = go.Figure()
spot_df = pd.DataFrame(data["spot"], columns=["t", "price"])
if not spot_df.empty:
    fig.add_trace(go.Scatter(x=end - spot_df["t"], y=spot_df["price"],
                             mode="lines", name="Chainlink spot"))
twap_df = pd.DataFrame(data["twap"], columns=["t", "twap"])
if not twap_df.empty:
    fig.add_trace(go.Scatter(x=end - twap_df["t"], y=twap_df["twap"],
                             mode="lines", name="Recorded 60s TWAP"))
if K is not None:
    fig.add_hline(y=K, line_dash="dash", line_color="green", annotation_text="K")
fig.update_layout(xaxis_title="seconds before end", yaxis_title="BTC/USD")
st.plotly_chart(fig, use_container_width=True)

st.subheader("2. Polymarket YES book")
book_df = pd.DataFrame(data["book"])
fig = go.Figure()
if not book_df.empty:
    for col, name in (("bid", "best bid"), ("ask", "best ask"), ("mid", "mid")):
        fig.add_trace(go.Scatter(x=book_df["tau"], y=book_df[col],
                                 mode="lines", name=name))
    bad = book_df[book_df["state"] != "verified"]
    if not bad.empty:
        fig.add_trace(go.Scatter(x=bad["tau"], y=bad["mid"], mode="markers",
                                 marker=dict(color="red", symbol="x"),
                                 name="book not verified"))
fig.update_layout(xaxis_title="seconds before end", yaxis_title="price")
st.plotly_chart(fig, use_container_width=True)
st.caption(f"Book rows: {len(book_df)}; non-verified: "
           f"{int((book_df['state'] != 'verified').sum()) if not book_df.empty else 0}")

st.subheader("3. Model probability vs market mid")
model_df = pd.DataFrame(model_rows)
if model_df.empty:
    st.info("No overlapping model and verified-book observations for this window.")
else:
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=model_df["tau"], y=model_df["model"],
                             mode="lines", name="model (c=1.62)"))
    fig.add_trace(go.Scatter(x=model_df["tau"], y=model_df["market"],
                             mode="lines", name="market mid"))
    fig.add_layout(dict(shape="line", x0=0, x1=0, y0=0, y1=1,
                        line=dict(color="green", dash="dash")))
    fig.update_layout(xaxis_title="seconds before end", yaxis_title="P(Up)")
    st.plotly_chart(fig, use_container_width=True)
