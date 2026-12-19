# CrossEdge — Phase 0

Paper-trading research only. No orders, no keys, no credentials in this repo.

## Setup

```sh
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

Hugging Face access for the public dataset shortcut uses your own local login
(`hf auth login`) and the dataset's conditions. No token is stored here.

## Phase 0 components

- `recorder/preflight.py` — Section 15 pre-flight checks (geoblock, Binance WS,
  Polymarket CLOB WS, RTDS/PolyBolt reachability).
- `recorder/discovery.py` — Gamma/CLOB market discovery plus Section 3 field
  verification. Markets with any unverifiable rule are recorded but flagged
  `simulation_eligible=false`.
- `recorder/book.py` — CLOB book state, delta replay, snapshot comparison.
- `recorder/ws.py` — reconnect/backoff reader with explicit gap flags.
- `recorder/storage.py` — raw JSONL.gz + ZSTD Parquet with `source_ts`,
  `received_ts`, and `gap_flags`.
- `recorder/feasibility.py` — $50 capital feasibility log; never gates recording.
- `recorder/run.py` — live recorder entry point:
  `.venv/bin/python -m recorder.run --seconds 180 --markets 1`.
- `ingest/` + `scripts/ingest_public.py` — download `BTC_clob`/`BTC_rtds` by
  manifest path, matching Binance `aggTrades`, verify delta replay, convert to
  ZSTD Parquet, delete raw only after verification. Sealed dates are refused
  via `config/holdout.json`.

## Tests

```sh
.venv/bin/python -m pytest -q
```

## Known Phase 0 findings

- Polymarket reference-price channels moved to PolyBolt and now require CLOB
  API credentials; Chainlink/TWAP feeds additionally require a Chainlink API
  key. Under the public-only constraint no live settlement stream is recorded.
- Current BTC 5m rules name a 60-second Chainlink TWAP and say "greater than or
  equal", but do not specify how the *starting* reference is captured (spot
  print vs TWAP). That field is flagged unverified, so no market is eligible
  for simulation until the rule is confirmed.
- At $50, one minimum-size order (~5 shares near 50¢ ≈ $2.50) exceeds the 1%
  ($0.50) cap. Feasibility is logged as `false`; recording is unaffected.
- Replaying `price_changes` reproduces 96.7% of gap-free public-dataset
  snapshots. The residual mismatches are small complementary size changes with
  no delta on that token, consistent with YES/NO matched-pair trades. Exact
  replay from single-token deltas is therefore not achievable; snapshots are
  authoritative and raw archives are kept by default. Complement handling is
  deferred to Phase 1 (where trade-direction inference is a critical task).
