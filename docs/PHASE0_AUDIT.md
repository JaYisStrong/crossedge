# CrossEdge v2.0 — Phase 0 Repository Audit

- **Audit date (UTC):** 2026-12-19
- **Repository:** `/Users/johnpaulculala/crossedge`
- **Controlling specification:** `docs/MASTER_SPEC_V2.md` (438 lines)
- **Decision applied:** parallel package at `src/crossedge_v2/`; existing v2.2 code and data remain in place
- **Phase status:** Phase 0 audit and Fact Register complete. No package code written. Work stops here for approval.

---

## 0. Executive summary

1. **Baseline preserved.** Existing v2.2 work was committed first as `8a99561` (`chore: snapshot CrossEdge v2.2 baseline`, parent `a520b43`), covering 39 files. `data/`, `.venv/`, and `.pytest_cache/` are gitignored. The `docs/` directory (the new master spec and Phase 0 documents) was excluded from that baseline snapshot so the baseline remains the existing v2.2 tree.
2. **Baseline test status:** `.venv/bin/python -m pytest -q` gives **44 passed, 7 xfailed** in 4.05s. All 7 xfails are "proposed" tests for unimplemented replay/joint-model work; green tests do not mean v2.0 features exist.
3. **Existing system is a Phase 0 v2.2 prototype, not the v2.0 two-engine system.** Working pieces include public preflight/discovery, a basic book-state delta replayer, a 30-second live recorder, public dataset download/conversion, holdout refusal in the CLI, a legacy TWAP-aware model, and a read-only Streamlit dashboard. Missing are the shared settlement/fee/metadata service, canonical event schema/storage, causal feature layer, Engine A, Engine B, independent paper brokers, risk controls, evaluator, experiment registry, pre-registration, and the no-live-trading static CI scan.
4. **Primary-source facts verified on 2026-12-19 UTC:** live Gamma rules now explicitly state resolution against the **60-second Chainlink TWAP at the end** versus the **60-second Chainlink TWAP at the beginning**, with equality resolving Up; the stream URL is `https://data.chain.link/streams/btc-usd-twap-60s-streams`; current fee docs specify `fee = C × feeRate × p × (1 - p)` with BTC 5/15-minute taker rate `0.05`, maker `0`, and live Gamma confirms per-market `feeSchedule`; live minimum order is `5` shares and tick is `0.01`; token mapping was verified for both sampled live markets. Details and source URLs are in `docs/FACT_REGISTER.md`.
5. **Material integrity defects found:**
   - Raw CLOB archives for the five training days are absent locally; replay can only be checked from parsed summaries (legacy replay match rate 96.70%).
   - `ingest/convert.py` fabricates `received_ts` with `utc_iso()` when a raw frame lacks a receive timestamp.
   - Dashboard holdout lookup fails open when `config/holdout.json` is missing, and the window loader has no holdout guard.
   - Dashboard window queries and features use `source_ts` rather than `received_ts`, violating the stated arrival-time/no-look-ahead rule.
   - `analysis/twap_model.py` uses a 1-second discrete sampling variance and log-ratio z, not the v2.0 B1 continuous variance and arithmetic-price normal formula.
   - Schema semantics collide: public ingestion stores Binance in `binance_trades` and CLOB in `trades`, while the live recorder stores both venues in `trades`; all 4,909 live tick rows lack `source_ts`.
   - `recorder/discovery.py` hardcodes `start_reference_price=False`, so every market is currently `simulation_eligible=false` even when live rules now explicitly specify TWAP at both ends.
   - No NTP/clock-offset logging, no SQLite, no required canonical event fields, no static no-live-trading CI scan, and legacy reports are not fully reproducible from the current local parsed tree.
6. **Data/holdout:** present parsed dates are only 2026-09-15 through 2026-09-19 and a 30-second live capture on 2026-11-28. No sealed 2026-11-01–27 data were present or read. Existing data and reports were not modified or deleted.
7. **Blocking questions are recorded in `docs/ISSUES.md`.** The most urgent are missing raw CLOB re-download policy, final holdout split/pre-registration policy, historical rule-text verification, live Chainlink unavailability, and the Gamma-vs-CLOB close-timestamp discrepancy.

---

## 1. Scope, method, and repository snapshot

### 1.1 Inspection method

- Read `AGENTS.md`, `README.md`, `SPEC.md`, and the controlling `docs/MASTER_SPEC_V2.md`.
- Read every Python source and test file under `recorder/`, `ingest/`, `scripts/`, `analysis/`, `dashboard/`, and `tests/` (3,288 lines total including config/markdown).
- Inspected Parquet metadata, row counts, schemas, topics, nulls, and venue values with `pyarrow`.
- Inspected every JSON report under `data/reports/` and the saved live-capture summary `data/phase0_summary.json`.
- Queried only public, unauthenticated endpoints: Polymarket Gamma, Polymarket CLOB REST, and the Polymarket docs site. No wallet, keys, authenticated endpoint, order endpoint, or signing library was used.
- Did not touch or analyze any date inside the sealed holdout range.

### 1.2 Git baseline and current changes

| Item | State |
|---|---|
| Baseline commit | `8a99561 chore: snapshot CrossEdge v2.2 baseline` |
| Parent commit | `a520b43 Initial project setup` |
| Files in baseline | 39 files (source, tests, config, README, `SPEC.md`, `AGENTS.md`, updated `.gitignore`) |
| `.gitignore` change | Added `.DS_Store` and `.pytest_cache/` before baseline commit |
| Data policy | `data/` is gitignored and was left untouched |
| Phase 0 docs | `docs/MASTER_SPEC_V2.md`, `docs/FACT_REGISTER.md`, `docs/ISSUES.md`, and this audit |

At baseline, `data/` contains approximately 108 MB raw and 112 MB parsed across the dates listed in Section 3. No historical dataset, model result, or report was deleted or overwritten.

---

## 2. Repository map

| Path | Role | Baseline assessment |
|---|---|---|
| `docs/MASTER_SPEC_V2.md` | Controlling v2.0 specification | Authoritative for the new package; legacy `SPEC.md` remains historical baseline reference |
| `AGENTS.md`, `SPEC.md`, `README.md` | Project rules, legacy v2.2 spec, Phase 0 notes | Useful context; contain legacy findings that must not be treated as v2.0 implementation |
| `recorder/preflight.py` | Public geoblock/Binance/CLOB/RTDS WebSocket preflight checks | Useful pattern; no credential storage; no NTP/clock-offset check |
| `recorder/discovery.py` | Gamma market discovery and rule verification | Partial; token mapping is parsed, but start-reference verification is hardcoded false |
| `recorder/book.py` | Aggregated book state, snapshot/delta replay, comparison | Useful simple implementation; no book integrity validation; aggregated levels only |
| `recorder/ws.py` | Reconnecting public WebSocket client with stall/disconnect/bad-frame gap logging | Useful; uses local wall clock only; no clock-offset tracking |
| `recorder/storage.py` | Raw JSONL.gz writer and ZSTD Parquet writer | Limited legacy schema; raw writer has no event IDs; no SQLite; no full market metadata preservation |
| `recorder/feasibility.py` | Legacy $50 / 1% per-order feasibility log | Works as a log; not a v2.0 risk engine |
| `recorder/run.py` | Live public recorder CLI | 30-second capture exists; source timestamp gap for Binance bookTicker; parses only selected fields |
| `ingest/sources.py` | HF cached dataset download + Binance archive download + day plan | Reusable public download helpers; relies on local HF login for the dataset; no checksum verification for Binance |
| `ingest/book_replay.py` | Verify CLOB delta replay between snapshots | Checks gap-free frame sequences; no complement-trade handling; no timestamp-order/duplicate/schema validation |
| `ingest/convert.py` | Raw CLOB/RTDS/Binance → Parquet conversion | Streams batches; fabricates missing receive time; schema/venue mismatches; raw deletion default risk |
| `ingest/holdout.py` | Fail-closed `Holdout` date guard | Good fail-closed core; only used by ingest script, not by dashboard loader |
| `scripts/ingest_public.py` | Public-data download/convert/verify CLI | Good holdout pre-check and replay gate; no daily coverage report automation |
| `analysis/twap_model.py` | Legacy v2.2 TWAP-aware probability model | Formula conflicts with v2.0 B1 closed form; treat as historical reference only |
| `dashboard/app.py` | Read-only Streamlit Phase 0 overview | Read-only queries; depends on legacy `safe_days` behavior |
| `dashboard/helpers.py` | Dashboard query/window helpers | Holdout lookup fails open; window data uses `source_ts` (look-ahead hazard) |
| `dashboard/pages/1_Window_replay.py` | Read-only window replay page | Hardcodes `C = 1.62`; uses legacy model and source timestamps; no v2 engines |
| `config/holdout.json` | Sealed dates 2026-11-01 through 2026-11-27 | Must remain sealed; not modified |
| `config/twap_start_reference.json` | Empirical TWAP-start confirmation record | Supporting historical artifact; references days not present in current parsed tree |
| `data/raw/`, `data/parsed/`, `data/reports/` | Gitignored data and reports | Preserved untouched; details in Section 3 |
| `tests/` | 13 test files | 44 passed, 7 xfailed; includes proposed tests not yet implemented |

---

## 3. Data inventory, schemas, and coverage

### 3.1 Present parsed data

| UTC date | `binance_trades.parquet` | `price_feed.parquet` | `trades.parquet` | Other tables | Raw files present |
|---|---:|---:|---:|---|---|
| 2026-09-15 | 1,114,230 | 251,232 | 407,273 (venue `clob`) | — | `BTC_rtds.jsonl.gz`, Binance aggTrades zip |
| 2026-09-16 | 945,839 | 249,791 | 399,657 (venue `clob`) | — | `BTC_rtds.jsonl.gz`, Binance aggTrades zip |
| 2026-09-17 | 627,457 | 252,326 | 381,798 (venue `clob`) | — | `BTC_rtds.jsonl.gz`, Binance aggTrades zip |
| 2026-09-18 | 1,038,895 | 252,388 | 409,663 (venue `clob`) | — | `BTC_rtds.jsonl.gz`, Binance aggTrades zip |
| 2026-09-19 | 522,752 | 252,829 | 301,759 (venue `clob`) | — | `BTC_rtds.jsonl.gz`, Binance aggTrades zip |
| 2026-11-28 | — | — | 1,062 (venue `binance`) | `ticks` 4,909; `markets` 1; `feasibility` 1; `gaps` 1 | `binance_2026-11-28T16.jsonl.gz` |

**Grand totals (present parsed files):** `binance_trades` 4,249,173; `price_feed` 1,258,566; `trades` 1,901,212 (1,900,150 CLOB + 1,062 live Binance); `ticks` 4,909; `markets` 1; `feasibility` 1; `gaps` 1.

**Coverage gaps:**

- No parsed or raw data exists locally for the sealed holdout dates 2026-11-01 through 2026-11-27.
- No raw `BTC_clob.jsonl.gz` exists for any of the five training days, despite parsed `book_updates` existing (see ISSUE-001).
- `data/parsed` lacks 2026-09-22 and 2026-09-23 even though reports and `config/twap_start_reference.json` reference them. Legacy report files exist in `data/reports/`, but full reproduction from local parsed data is not possible.
- The 2026-11-28 data is a 30-second live capture, not a full trading day.

### 3.2 Existing Parquet schemas

All tables share three columns (`recorder/storage.py:21-25`):

`source_ts: string`, `received_ts: string`, `gap_flags: string`.

`SCHEMAS` (`recorder/storage.py:27-69`) adds:

- `ticks`: `venue`, `symbol`, `bid`, `ask`, `bid_size`, `ask_size`
- `trades`: `venue`, `asset_id`, `price`, `size`, `side_field`
- `book_updates`: `venue`, `asset_id`, `event_type`, `top_bids_json`, `top_asks_json`, `best_bid`, `best_ask`
- `markets`: `slug`, `condition_id`, `yes_token_id`, `no_token_id`, `settlement_source`, `settlement_timestamp`, `equality_is_up`, `fee_rate`, `tick_size`, `min_order_size`, `simulation_eligible`, `exclude_reasons`
- `feasibility`: `slug`, `condition_id`, `capital`, `max_per_order_usdc`, `price`, `min_order_size_shares`, `minimum_order_cost_usdc`, `feasible`, `recording_blocked`
- `price_feed`: `topic`, `asset`, `value`, `raw_value`
- `gaps`: `source`, `detail`

The schema is missing the v2.0 event-contract fields: `event_id`, unified `source`, `market_id`, `ingestion_timestamp`, `payload`, and `data_quality_status`. It has no typed adverse/dirty flag beyond a free-text `gap_flags`. `binance_trades` is written by `ingest/convert.py` using the `trades` schema but has no entry in `SCHEMAS`; the dashboard whitelists it as a special case (`dashboard/helpers.py:19-20`, `tests/test_dashboard.py`).

### 3.3 `price_feed` data-quality audit

| Date | Rows | Blank topic | Rows with null `value` | Rows with null `source_ts` | Topics observed |
|---|---:|---:|---:|---:|---|
| 2026-09-15 | 251,232 | 607 | 1,489 | 607 | chainlink 83,242; TWAP30 83,564; TWAP60 83,525; `crypto_prices` 294; blank 607 |
| 2026-09-16 | 249,791 | 580 | 1,453 | 580 | chainlink 82,745; TWAP30 83,112; TWAP60 83,063; `crypto_prices` 291; blank 580 |
| 2026-09-17 | 252,326 | 591 | 1,476 | 591 | chainlink 83,590; TWAP30 83,943; TWAP60 83,907; `crypto_prices` 295; blank 591 |
| 2026-09-18 | 252,388 | 595 | 1,474 | 595 | chainlink 83,613; TWAP30 83,959; TWAP60 83,928; `crypto_prices` 293; blank 595 |
| 2026-09-19 | 252,829 | 594 | 1,485 | 594 | chainlink 83,771; TWAP30 84,102; TWAP60 84,065; `crypto_prices` 297; blank 594 |

Observations:

- Blank-topic rows have null value and null `source_ts`; `crypto_prices` rows have null values; TWAP30/TWAP60 each have ~290–300 null values per day.
- `crypto_prices_chainlink` has zero null values on all five days.
- These rows are not explicitly flagged in `gap_flags`; a downstream user must parse `topic`/`value` and decide. v2.0 needs schema validation and data-quality status rather than silent pass-through.

### 3.4 `trades` venue/schema collision and live-capture issues

- Converted public days put **CLOB only** in `trades.parquet` and **Binance only** in `binance_trades.parquet` (`ingest/convert.py:96-101`).
- The live recorder puts **both** Binance trades and CLOB trades into `trades` (`recorder/run.py:55-62,105-112`); on 2026-11-28 `trades.parquet` contains 1,062 venue=`binance` rows and no `binance_trades` file.
- All 4,909 parsed `ticks` rows from 2026-11-28 have `source_ts = null`; `recorder/run.py:45` reads `data.get("T")` for the Binance feed. No fallback/flag is encoded for that field absence.
- The saved live capture (`data/phase0_summary.json`, 30 seconds on 2026-11-28) recorded 1 market, `frames: {binance: 5971, clob: 1}`, 1 stall gap (`no frame in 15.0s`), `simulation_eligible=false`, and infeasible $50 capital: max per order $0.50 versus minimum order cost $2.575 (5 shares at $0.515). This is consistent with `data/parsed/2026-11-28/feasibility.parquet`.
- No raw live market metadata archive was captured for future discovery beyond the single summary; the persisted `markets` schema omits rule text, fee exponent/taker-only/rebate fields, and raw payloads.

### 3.5 Reports inventory and findings (`data/reports/`)

Present artifacts: `model_vs_market.json`, `model_vs_market_partial.json`, `overconfidence.json`, `leadlag_results.json`, `leadlag_partial.json`, `alignment_grid.json`, `aobs_step_hold.json`, `variance_ratios.json`, `late_anomalies.json`, `calibration_shifted.json`, and `leadlag_samples_2026-09-{15,16,19,22,23}.parquet`.

Key findings from the legacy reports (treated as historical v2.2 artifacts, not v2.0 verdicts):

- **Model vs market midpoint (`model_vs_market.json`):** 1,189 records over 5 days (fit Sep 15–16, 19; test Sep 22–23), taus 60/120/180/240, `C=1.62`. Market midpoint beats the model on Brier and log loss at every tau. Example tau=240: model Brier 0.2160 / log loss 0.6210 vs market 0.2139 / 0.6169. At tau=60: model Brier 0.0929 / log loss 0.3026 vs market 0.0896 / 0.2932. In the test-day logistic comparison, adding the model weight was negative and did not improve test log loss (`market_only` 0.4719; `market_plus_model` 0.4721).
- **Overconfidence (`overconfidence.json`):** fitted calibration multiplier `c` is well above 1 (overall 1.80 for sigma120, 1.62 for sigma300; in the 10–1s bucket for sigma120, `c = 3.0`), i.e. the legacy model is overconfident.
- **Lead-lag (`leadlag_results.json`):** 55,780 samples; verdict `h1.pass=false` and `h2.pass=false`; all rule_a/rule_b/rule_c flags false. Base `L=500ms` slopes are negative or confidence intervals cross zero; the short `L=50ms` horizon shows a positive slope but fails the specified gate; all tradable net-mean subsets have 95% CIs crossing zero (for example h1_L500: n_selected 24, mean net 0.0266, CI [-0.0080, 0.0708]). Example fit/test slopes: h0.5_L500 fit -0.0061 CI [-0.0150, 0.0021], test -0.0153; h1_L500 test -0.0294 CI [-0.0430, -0.0162].
- **TWAP-start empirical record (`config/twap_start_reference.json`):** 8 training days, 2,287 windows; TWAP start 99.7814% match vs spot start 92.2606%; five residual near-equality cases attributed to 1–2s observation offsets; `holdout_dates_touched: false`. This supports the current live rules' TWAP-at-beginning wording but is not itself primary-source rules text, and its extra days are not in the local parsed tree.
- **Supporting diagnostics:** `alignment_grid`, `variance_ratios` (R1 ~2.15 overall; R2 ~1.14 overall), `aobs_step_hold` (step-hold approximation error differs by case), `late_anomalies` (near-certainty late-window misses), and `calibration_shifted` (offset/tolerance versions with reliability bins) are present; they are legacy evidence and not v2.0 pre-registered results.

---

## 4. What works and what is missing versus `MASTER_SPEC_V2.md`

### 4.1 Working baseline components

- **Public preflight and feed client:** geoblock response is interpreted without storing an IP; Binance/CLOB WebSocket URLs and gap flags exist; reconnect/backoff/stall/bad-frame handling is implemented in `recorder/ws.py`; `preflight.py` uses public endpoints only.
- **Market discovery/token mapping:** `parse_market` requires exactly one market per event and pairs outcomes with token IDs (`recorder/discovery.py:65-90`); it parses fee/tick/minimum fields and returns the raw payload. This is a useful base after fixing start-reference verification and timestamp rules.
- **Aggregated book-state replay:** `BookState` applies snapshots and absolute-size price changes; `replay` and `compare_books` are tested by synthetic unit tests. It correctly treats the public feed as aggregate price levels with no queue identity.
- **Raw/Parquet writer skeleton:** raw JSONL.gz by source/hour and ZSTD Parquet by UTC date exist; feasibility logging is decoupled from recording; gap events are stored.
- **Public dataset ingest:** `ingest/sources.py` supports HF cached-file download for `BTC_clob`/`BTC_rtds`, Binance archive download, and a per-day manifest plan; `scripts/ingest_public.py` checks holdout dates before work and can run replay verification before marking a day converted.
- **Holdout guard core:** `ingest/holdout.py` fails closed if config is missing/malformed and rejects every date in the declared range. `scripts/ingest_public.py` calls it before downloading.
- **Read-only legacy dashboard:** all queries are SELECT-only against local Parquet; tests cover date path validation and query rejection of non-SELECT SQL.

### 4.2 Defects, gaps, and migration actions

| ID | Severity | Area | Finding and evidence | Required v2.0 action |
|---|---|---|---|---|
| D-01 | High | Architecture | No shared settlement engine, fee/metadata service, causal feature layer, Engine A, Engine B, paper broker, risk controls, evaluator, experiment registry, or `src/crossedge_v2/` package exists. | Build parallel package in phases per Section 6 below; do not overload legacy modules or silently promote v2.2 strategy code into v2.0 engines. |
| D-02 | High | Data preservation | Raw `BTC_clob` archives for training days are absent; legacy README says replay match was only 96.70%. | Resolve ISSUE-001 (recommended re-download non-holdout raw CLOB with preservation); make raw-first and no-delete the default for v2. |
| D-03 | High | Timestamp integrity | `ingest/convert.py:121,161` uses `received or utc_iso()`, assigning current wall-clock receive time to frames with missing receive timestamps. | Never fabricate timestamps; reject/flag `received_ts_missing` and emit data-quality status; cover with tests for missing/out-of-order/duplicate timestamps. |
| D-04 | High | Holdout safety | `dashboard/helpers.py:23-28` returns an empty set when holdout config is missing, so `safe_days` fails open. `load_window_data` (`:80-148`) accepts any date without checking holdout. | Centralize fail-closed holdout guard for every read/query entry point; test missing config and sealed-date access refusal. |
| D-05 | High | No-look-ahead | Dashboard uses `source_ts` ordering/filtering (`dashboard/helpers.py:98-148`), not arrival time; dashboard `price_feed` values are historical archived rows, but the rule stated in `recorder/storage.py:3-5` requires analysis to filter on receive/availability time. | v2 features/snapshots use an explicit availability-time rule (`received_ts` for recorded data, configured delay for archival Binance); add truncated-history no-look-ahead tests; do not reuse legacy helpers unchanged. |
| D-06 | High | Legacy model correctness | `analysis/twap_model.py:36-40` uses `_sampling_variance` (1-second discrete) instead of v2.0 B1 variance `tau^3/10800` / `tau-40`; `:62` uses `ln(m/K)` vs B1 arithmetic-price normal `(mean-K)/sqrt(variance)`; tests lock in 1-second MC behavior. | Implement B1 fresh from the master spec and verify against documented high-resolution Monte Carlo; keep old model/report as historical artifacts only (ISSUE-008). |
| D-07 | High | Replay correctness | `ingest/book_replay.py` reproduces only 96.70% of legacy gap-free snapshots; mismatches are not resolved; no complement-trade handling; no explicit delta timestamp ordering, duplicate detection, or schema validation. | Treat snapshots as authoritative re-anchors; implement and test complement/inferred-event handling only against verified raw data; never use unverified replayed depth for fills. |
| D-08 | High | Event schema | Shared legacy schema lacks canonical `event_id`, unified `source`/`market_id`, `ingestion_timestamp`, `payload`, and `data_quality_status`. Live `trades` mixes Binance and CLOB while converted `trades` is CLOB-only and `binance_trades` is outside `SCHEMAS`. All 4,909 live ticks have null `source_ts`. | New canonical event model and storage layer; validate source-specific payloads; unify venue/trading tables; store source timestamp when available and flag missing `T` rather than null-silent. |
| D-09 | High | Market/rule verification | `recorder/discovery.py:106` hardcodes `start_reference_price=False`, and `:113-117` adds the exclusion reason, so no market is `simulation_eligible`. Current live rules do state TWAP at both ends. | Parse and verify per-market rule text and metadata; store verified flags and raw record; handle historical partial verification via ISSUE-003. |
| D-10 | High | Live settlement data | Real-time Chainlink/TWAP feed unavailable under public-only/no-credential constraint; live recorder captures only Binance/CLOB. | Implement historical replay mode using archived observations; label live settlement data unavailable and emit `DATA_INVALID`/incomplete settlement markers; never substitute Binance (ISSUE-004). |
| D-11 | Medium | Market metadata completeness | `markets` Parquet schema stores only a subset of parsed metadata; rule text, fee exponent/taker-only/rebate, and raw payload are not persisted for general markets; only one live `phase0_summary.json` keeps raw. | Persist raw market event payload + parsed fields + rule verification status in durable storage (SQLite/markets and raw archive). |
| D-12 | Medium | Timestamp discrepancy | Live Gamma `endDate` is exact close (slug epoch + 300s) but CLOB `end_date_iso` returned midnight UTC for both sampled markets. | Use validated Gamma `endDate` as canonical candidate close; store both; cross-check slug; do not schedule settlement/order expiry from CLOB date alone (ISSUE-005). |
| D-13 | Medium | Fee field discrepancy | CLOB legacy `maker_base_fee`/`taker_base_fee` = 1000 conflicts in appearance with Gamma `feeSchedule.rate=0.05`; docs formula is verified. | Fetch and use Gamma `feeSchedule` + docs formula; retain raw values and log discrepancy (ISSUE-006). |
| D-14 | High | Paper-only CI | No static scan test exists to fail on order-signing libraries, wallet/key handling, or order-submission endpoints. Existing repo has no order code, but the required CI proof is unimplemented. | Add the static scan test at the start of Phase 1 and run it in every phase gate. |
| D-15 | Medium | Storage/experiments | No SQLite database or tables for markets, predictions, orders, fills, positions, settlements, experiments, model versions, risk events, or decision logs; no experiment registry/count of configurations. | Add SQLite schema and deterministic experiment IDs per spec Sections 4.3, 11, and 15 before model/execution phases. |
| D-16 | Medium | Clock/offset logging | No NTP or clock-offset check/logging in preflight, recorder, or storage; `ws.py` uses local wall clock only. | Add startup/periodic clock-offset measurement, configurable threshold, logging, and warning behavior (Phase 1). |
| D-17 | Medium | Environment reproducibility | `requirements.txt` omits imports actually used by code/tests: `numpy`, `pandas`, `plotly`, `streamlit` (also no pinning). | Use a complete pinned v2 environment/`pyproject.toml`; verify install from clean environment in Phase 1. |
| D-18 | Medium | Test evidence | 7 tests are xfailed for unimplemented proposed fixes/models; passing tests do not cover v2.0 settlement, B1 closed form vs MC, fees, features, broker, risk, evaluator, or static scan. | Add synthetic tests first for critical tasks (fill simulator, PnL/probability statistics) and convert only when real implementations exist; never remove xfail markers as a shortcut. |
| D-19 | Medium | `_mid`/outcome assumption | `recorder/run.py:24-35` falls back to `outcomePrices[0]` without checking that index 0 corresponds to Up/YES; relies on Gamma `bestBid`/`bestAsk` otherwise. | Compute mid from validated Up/YES and Down/NO token mapping; never assume array index 0 is Up. |
| D-20 | Medium | Legacy dashboard/reporting | Dashboard hardcodes `C = 1.62` in `1_Window_replay.py:28`; only legacy model shown; no engines side by side, risk status, fill model, markouts, or machine-readable evaluator reports. | Build v2 reporting/evaluator against validated config and SQLite/Parquet snapshots; do not present legacy dashboard as v2.0 results. |
| D-21 | Low | Daily coverage | No daily data-coverage report or staleness monitor exists; legacy docs mention manual findings. | Add automated coverage report (rows, gaps, missing topics, timestamp ranges, holdout exclusion) in Phase 1. |
| D-22 | Medium | Report reproducibility | Legacy reports reference 2026-09-22/23 parsed data not present locally; resulting numbers cannot be re-derived from the current tree; no generating scripts committed. | Preserve reports as historical v2.2 artifacts; write v2 reports with committed experiment/model configs and reproducible scripts. |

---

## 5. Existing tests and verification status

### 5.1 Test suite

Command: `.venv/bin/python -m pytest -q`

Result: **44 passed, 7 xfailed**.

Xfailed tests (reasons in test files):

- `tests/test_joint_model_proposed.py` — 4 xfails: joint `(c, eta)` model not implemented yet.
- `tests/test_replay_fix_proposed.py` — 3 xfails: proposed complement-trade fix, deferred post-snapshot delta ordering, and snapshot-only-change classification.

Passing tests cover: book snapshot/delta replay and synthetic comparison; discovery parsing; feasibility/storage basics; holdout refusal; preflight helpers; sources/convert filtering; dashboard SELECT-only/path validation; and synthetic TWAP proposed tests (which encode the legacy discrete-step convention, not the v2.0 closed form).

### 5.2 Static and dynamic verification in this phase

- `git status` checked before/after baseline; baseline commit hash recorded.
- Parquet schema/count/null/topic/venue audit run locally via `pyarrow`; no writes.
- Primary-source retrieval on 2026-12-19 UTC:
  - Gamma live markets `btc-updown-5m-1797678900` and `btc-updown-5m-1797679200` (rules, metadata, fees, tokens, endDate).
  - CLOB `/markets/{condition_id}` and `/book?token_id=...` for sampled Up token.
  - `https://docs.polymarket.com/trading/fees.md` (fee formula, rate table, maker/rebate/rounding text).
  - Chainlink stream URL attempted; returned HTTP 429/Vercel checkpoint (not used as content evidence).
- No order, signing, wallet, or authenticated API calls were made.

### 5.3 Known limitations of this audit

- Legacy replay 96.70% cannot be independently re-run because raw CLOB archives are absent.
- Live endpoint observations are point-in-time samples; rules/fees can change and must be re-checked at runtime and each phase.
- Historical rule verification at the per-market level is incomplete where stored rule text does not spell out both TWAP endpoints.
- Public Chainlink live streaming was not available; no substitute was attempted.

---

## 6. Implementation and migration plan for the parallel v2.0 package

### 6.1 Overall approach

Build `src/crossedge_v2/` as a new package that owns the v2.0 shared layers, engines, brokers, risk, and evaluator. Leave all existing `recorder/`, `ingest/`, `analysis/`, `dashboard/`, `tests/`, config files, data, and reports in place. Reuse baseline ideas/code only after tests demonstrate equivalence to the v2.0 requirements.

Proposed physical separation:

- **Code:** `src/crossedge_v2/...` with new pytest suite under `tests_v2/` (or equivalent clearly separated test path).
- **New data:** proposed `data/v2/raw/`, `data/v2/parquet/`, `data/v2/crossedge_v2.sqlite`, `data/v2/reports/` so legacy `data/raw`, `data/parsed`, and `data/reports` remain untouched. Final data path can be adjusted with approval.
- **Config:** new validated v2 config (for example `config/v2/`) with explicit `verified` flags; keep `config/holdout.json` sealed and share its date range. No credential files; no wallet fields.
- **Docs:** `docs/FACT_REGISTER.md` (created), `docs/ISSUES.md` (created), `docs/PREREGISTRATION.md` (Phase 7, before final test), plus per-phase reports.

### 6.2 Baseline-to-v2 component mapping

| v2.0 component | Existing baseline | Migration action |
|---|---|---|
| Public data recorder / raw preservation | `recorder/ws.py`, `run.py`, `storage.py`, `preflight.py`, `ingest/sources.py` | Adapt reconnect/stall patterns and public probe logic; replace schema with canonical event model; add NTP offset, validation, dedup, out-of-order handling, raw-first writes, and daily coverage report. Keep exchange/Binance archive logic only after verifying contract. |
| Canonical storage | `recorder/storage.py`, `ingest/convert.py` | New Parquet (partitioned by date/source) + SQLite schema; ensure raw payload and market metadata persisted; never fabricate receive timestamps; metadata contract tests. |
| Market metadata / fees / token mapping | `recorder/discovery.py`, `run.py::_mid`, `feasibility.py` | New shared metadata service fetching Gamma/CLOB per market, validating outcomes↔tokens, tick/min/fee fields, close timestamp and rule verification; fee formula per docs + Gamma schedule. |
| Holdout guard | `ingest/holdout.py` (good fail-closed) vs `dashboard/helpers.py` (fail-open) | New unified fail-closed guard used by ingestion, feature building, evaluation, and reporting; tests for missing config and sealed dates. |
| Historical settlement reconstruction | Parquet `price_feed` / reports | New settlement engine with configurable models (`twap60_final_window`, `spot_at_close`, equality rule), reconstruction from Chainlink observations, completeness flags, no interpolation, and tests for all required edge cases. |
| Causal feature layer | None (legacy dashboard uses source timestamps) | New feature builder with explicit availability-time semantics and truncated-history invariance tests. |
| B0/B1/tail models & calibration | `analysis/twap_model.py`, legacy overconfidence reports | Reimplement B0/B1 from spec; verify B1 closed form against Monte Carlo; tail adjustments/Platt/isotonic on validation only; report calibration by z/time buckets; never reuse legacy formula silently. |
| Engine A | None | New interface implementation with A0→A4 ladder strictly validated by out-of-sample log-loss/calibration; shared feature/pricer/market data; maker-first + taker benchmark. |
| Engine B | None | New late-window fair-value sniper using B0/B1/tail model, gates, strict entry checks, conservative fill assumptions; taker benchmark primary per section 7.5. |
| Paper broker & risk | `feasibility.py` only | New independent broker instances with queue/fill models (optimistic/base/conservative; queue marked uncertain), order lifecycle, partial fills, fees, markouts, positions, risk limits; paper broker never imports live order clients. |
| Evaluator & reports | Legacy JSON reports, read-only dashboard | New evaluator reading only logged decisions/fills/settlements; identical windows/fees/fill models/outcomes; block-bootstrap CIs, multiple-comparison registry, verdicts; machine-readable + readable reports; side-by-side dashboard. |
| CI safety | None | Add static scan test (no live-trading/order-signing/wallet/key code, no order endpoints) immediately in Phase 1 and run in every phase. |

### 6.3 Phased delivery and gates

| Phase | Planned deliverables | Exit gate / critical tests |
|---|---|---|
| **0 (complete)** | This audit, `docs/FACT_REGISTER.md`, `docs/ISSUES.md` | User approval of Phase 0 findings and open decisions before any package code. |
| **1** | `src/crossedge_v2` skeleton; canonical config/schema; raw recorder + validators; Parquet/SQLite; NTP offset; static scan; daily coverage report; recorder running continuously. | Synthetic tests for schema, missing/duplicate/out-of-order timestamps, staleness, holdout fail-closed, raw preservation, static scan. |
| **2** | Shared market metadata/fee service; token mapping; timestamp validation; settlement engine with configurable models; replay foundation. | Tests: equality→Up, above/below K, missing settlement data, partial closing-window, duplicates/out-of-order, TZ/day boundaries, market rollover, fee formula/dynamic fetch, tick/minimum, token mapping. |
| **3** | Causal features + availability-time snapshots. | Truncated-history no-look-ahead tests identical values; feature reproducibility report. |
| **4** | B0/B1 pricers, MC verification, tail adjustments, tail-bucket calibration, gates/decisions. | B1 closed form vs MC tolerance documented; calibration report; Brier/log loss vs market midpoint; B first. |
| **5** | Paper broker (fill models, queue/latency, order lifecycle, fees, markouts, PnL) + risk controls; static paper-only proof. | Synthetic tests first for fill simulator/PnL/probability stats; post-only, partial fills, cancels, expiries, queue uncertainty, risk limits; no-live static scan passes. |
| **6** | Engine A (A0–A4 ladder, calibration/disagreement, selective execution, maker/taker benchmark). | Validation ablations with confidence intervals; no manual coefficient tuning; gates logged. |
| **7** | Evaluator/replay, walk-forward splits, benchmarks, block-bootstrap CIs, robustness/fragility tests; `docs/PREREGISTRATION.md` committed before test period. | Pre-registration frozen before touching final holdout; identical-conditions evaluator tests; one touch of final test per frozen config. |
| **8** | Paper-live public-feed observation for both engines; compare replay vs live. | No live orders; Chainlink unavailability handled per ISSUE-004; divergence reports. |
| **9** | Final report with verified/unverified assumptions, coverage, calibration, execution/markouts, robustness, head-to-head, verdicts from allowed set. | All acceptance criteria from Section 17; all tests including static scan pass. |

### 6.4 Migration safeguards

- No deletion, overwrite, or rewrite of legacy data or reports; no destructive migration.
- New adapters may read legacy parsed tables read-only only after schema/date validation; legacy data with fabricated/missing timestamps or dirty topics must not be silently treated as verified v2 data.
- Keep `config/holdout.json` unchanged and sealed; no holdout download or analysis until Phase 7 gates and pre-registration.
- Reuse existing code only with tests; any code copied from `recorder/`/`ingest/` must be reviewed for live-trade prohibition and must not import an order client.
- Preserve the legacy `README.md`/`SPEC.md` history; add links to v2 docs without deleting prior findings.

---

## 7. Approval requests before writing package code

Please approve or amend the following (full detail in `docs/FACT_REGISTER.md` and `docs/ISSUES.md`):

1. **Fact Register statuses and source hierarchy** — especially live-rule verification (Chainlink TWAP60 at both ends, equality Up), fees from docs + Gamma `feeSchedule`, and canonical close from Gamma `endDate` with CLOB timestamp logged as a discrepancy (ISSUE-005/006).
2. **Raw CLOB policy** — approve re-downloading non-holdout training raw files for replay verification versus proceeding parsed-only with `unverified` labels (ISSUE-001).
3. **Holdout/final test policy** — keep 2026-11-01–27 sealed as final test and restrict Phase 1 downloads to earlier dates until pre-registration (ISSUE-002).
4. **Historical rule verification policy** — exclude or label legacy windows whose stored rule text does not explicitly verify the opening reference (ISSUE-003).
5. **Phase 8 scope under unavailable live Chainlink** — historical replay only for settlement-dependent engines, or observe plumbing with `DATA_INVALID`/unavailable markers (ISSUE-004).
6. **Budget/execution policy** — unit-share research primary plus separate executable-size/$50 risk report; decide treatment of legacy 1% per-order cap (ISSUE-007).
7. **B1 migration decision** — replace legacy discrete/log-ratio B1 behavior with spec continuous/arithmetic-price formula + new MC verification (ISSUE-008).
8. **Permission to begin Phase 1 only after your response.** No `src/crossedge_v2/` files have been created.

---

## 8. Phase 0 deliverables checklist

- [x] Existing repository fully inspected (specs, docs, config, all source, all tests, data schemas, reports, raw/parsed coverage).
- [x] Existing v2.2 baseline snapshotted in git (`8a99561`).
- [x] Repository audit write-up with defects, missing modules, schemas, reports, and migration plan (this file).
- [x] `docs/FACT_REGISTER.md` with all 10 initial rows plus discovered metadata discrepancies, primary-source URLs, retrieval date, configurable resolution actions, and verified/partial/unverified flags.
- [x] `docs/ISSUES.md` documenting missing raw data, holdout split, historical rules, unavailable live Chainlink, metadata discrepancies, budget policy, and B1 migration.
- [x] No package code written; no data modified; no destructive migration.
- [ ] **Awaiting user approval before Phase 1.**
