# Paper-Live Observation (Phase 8)

**Mode:** 100% paper-only, public feeds only. No orders, signing, wallets, credentials, authenticated endpoints, or live fallback.

The paper-live runner is a **separate read-only public-feed consumer**. It does not attach to, signal, restart, or modify the live recorder (PID 14662). It writes to its own SQLite/Parquet/JSONL paths so it cannot contend with the recorder's storage.

## Launch

Terminal runner:

```bash
cd /Users/johnpaulculala/crossedge
PYTHONPATH=src .venv/bin/python -m crossedge_v2.paper_live \
  --config config/v2/paper_live.json \
  --max-runtime 900
```

Read-only Streamlit tab:

```bash
cd /Users/johnpaulculala/crossedge
.venv/bin/streamlit run dashboard/pages/2_Paper_live.py
```

The page auto-refreshes every 2 seconds, opens `data/v2/paper_live.sqlite` with `mode=ro`, and sets `PRAGMA query_only=ON`; it never writes.

## Behavior

- Discovers rolling BTC 5-minute Up/Down windows from public Gamma.
- Subscribes only to the current window's Up/Down CLOB assets on the public WebSocket.
- Forces a clean resync at every 5-minute boundary: old paper orders are cancelled, the old book/queue state is discarded, and the new window stays `RESYNCING` until fresh two-sided snapshots arrive for both tokens.
- Strictly filters `price_change` entries by `asset_id`; mirrored opposite-token updates cannot corrupt a book.
- Verifies monotonic level order on every snapshot and canonicalizes the venue's worst-to-best ordering before computing best bid/ask.
- Handles Gamma `eventMetadata.priceToBeat = null` without stalling the window state machine, then backfills `priceToBeat`/`finalPrice` asynchronously and settles paper positions/outcomes when Gamma publishes them.
- Runs Engine A (maker-first) and Engine B (late-window) side by side with independent paper brokers per engine and execution role.
- Uses the conservative queue model, 500 ms primary latency scenario, fetched per-market fees, and zero maker rebate.
- Schedules +1s/+5s/+30s and settlement markouts for simulated fills.
- Displays side-by-side ANSI status with `NO_TRADE` reasons, sources, queue, fills, PnL, and markouts.

## Chainlink boundary

Live Chainlink is unavailable under public-only constraints and `chainlink_live_enabled` remains `false`. A Binance+Coinbase 60-second TWAP proxy may be used only as a clearly labelled Engine B model input when the strict strike-agreement filter passes. It never settles a market and is never labelled Chainlink. Settlement outcomes come from Gamma.

## Storage

- SQLite: `data/v2/paper_live.sqlite`
- Parquet: `data/v2/paper_live/parquet/`
- JSONL status: `data/v2/paper_live_status.jsonl`

## Tests

```bash
PYTHONPATH=src .venv/bin/python -m pytest -q tests_v2/test_paper_live.py tests_v2/test_no_live_trading.py
```
