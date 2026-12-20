# Paper-Live Observation (Phase 9)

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
- Tracks NEX `epoch`/`seq` per asset on snapshots and per entry on `price_change`. Any sequence gap or epoch rollover forces `RESYNCING`; empty `hash` fields are ignored with a debug log.
- Rolls back any price delta that would cross the book, logs the full offending delta and before/after best bid/ask diagnostics, records `crossed_delta`, and forces `RESYNCING` until fresh snapshots arrive.
- Persists `window_sessions` on every `RESYNCING -> ACTIVE -> SETTLED` transition, including `transition_reason`, `latest_epoch`, and `latest_seq`. The runner upgrades existing databases by adding those columns if absent.
- CLOB WebSocket `ping_interval` and `ping_timeout` are configurable (`clob_ping_interval_seconds`, `clob_ping_timeout_seconds`, default 20 seconds each) and forwarded to the public websocket connection.
- Handles Gamma `eventMetadata.priceToBeat = null` without stalling the window state machine, then backfills `priceToBeat`/`finalPrice` asynchronously and settles paper positions/outcomes when Gamma publishes them.
- Runs Engine A (maker-first) and Engine B (late-window) side by side with independent paper brokers per engine and execution role.
- Uses the conservative queue model, 500 ms primary latency scenario, fetched per-market fees, and zero maker rebate.
- Schedules +1s/+5s/+30s and settlement markouts for simulated fills.
- Displays side-by-side ANSI status with `NO_TRADE` reasons, sources, queue, fills, PnL, and markouts.

## Calibration modes

- `live_warmup` (default when config keys are omitted): no frozen calibrator; both engines start with an empty observation gate until live bucket samples accumulate.
- `frozen_validation`: requires `calibrator_path`, `calibrator_sha256`, and `calibration_source = "validation_2026-09-18"`. The runner verifies the artifact's SHA-256 and schema before using it, and refuses mismatched, unhashed, or leaky artifacts.
- The checked-in artifact is `config/v2/calibration/validation_2026-09-18.json`, built deterministically by `scripts/build_paper_live_calibrator.py` from the September train+validation dates `2026-09-15..2026-09-18` only. The final test day `2026-09-19` and sealed holdout `2026-11-01..27` are never read.
- The frozen artifact selects Engine A `A0`, Engine B `volatility_multiplier` (`multiplier=1.5`, `df=6.0`), per-bucket 95% Wilson gates, and the train+validation fill-probability Platt calibration. Live bucket observations/wins are counted once per `(window_id, engine)` at settlement and reported alongside the frozen gates; decisions remain under the 95% Wilson lower-bound gate and the preregistered minimum sample requirements.

## Chainlink boundary

Live Chainlink is unavailable under public-only constraints and `chainlink_live_enabled` remains `false`. A Binance+Coinbase 60-second TWAP proxy may be used only as a clearly labelled Engine B model input when the strict strike-agreement filter passes. It never settles a market and is never labelled Chainlink. Settlement outcomes come from Gamma.

## Storage

- SQLite: `data/v2/paper_live.sqlite` (`window_sessions` now stores `transition_reason`, `latest_epoch`, `latest_seq`)
- Parquet: `data/v2/paper_live/parquet/`
- JSONL status: `data/v2/paper_live_status.jsonl`

## Tests

```bash
PYTHONPATH=src .venv/bin/python -m pytest -q \
  tests_v2/test_paper_live_calibration.py tests_v2/test_paper_live.py \
  tests_v2/test_feeds.py tests_v2/test_no_live_trading.py
```
