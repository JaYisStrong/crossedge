# CrossEdge v2.0 — Phase 1 Report

**Date:** 2026-12-19 UTC  
**Status:** Phase 1 implementation complete; waiting for Phase 2 approval  
**Paper-only:** yes — no live order, signing, wallet, credential, or authenticated trading code/configuration

## 1. Scope and stop condition

Phase 1 covers the public-data recorder and integrity layer in `src/crossedge_v2/`, synthetic/support tests in `tests_v2/`, and recorder configuration in `config/v2/recorder.json`.

Legacy v2.2 source, tests, configuration, and historical data were not modified. The pre-existing baseline tests still pass unchanged (44 passed, 7 expected failures); all new Phase 1 tests are under `tests_v2/`.

> **Phase 2 approval is required before proceeding.** No Phase 2 critical-task logic has been implemented in this phase: no fill simulator, PnL/probability statistics, trade-direction inference, lead-lag/model statistics, or train/holdout split logic. Settlement labels/fee/label derivation and replay analysis are also deferred.

## 2. What was inspected

- `docs/MASTER_SPEC_V2.md` data-layer, paper-only, schema/integrity, and Phase 1 recorder requirements (sections 1–4, 16–17).
- `docs/PREREGISTRATION.md` decisions D1–D7 and the sealed holdout definition.
- Existing legacy v2.2 package layout and test baseline before adding the new package.
- Public endpoint reachability for Binance, Coinbase, Polymarket CLOB, and Gamma using unauthenticated requests only.
- Public Hugging Face raw-archive manifest and local public cache for the approved non-holdout acquisition dates.

## 3. Implemented modules

| Module | Phase 1 responsibility |
|---|---|
| `timeutil.py` | Strict UTC parsing/formatting and epoch conversion; rejects naive/invalid timestamps and never fabricates timestamps. |
| `holdout.py` | Fail-closed holdout guard loaded from `config/holdout.json`; refuses sealed dates before path creation or reads. |
| `config.py` | Strict validated recorder configuration, public-endpoint URL checks, explicit `chainlink_live_enabled=false` enforcement, and `StoragePaths`. |
| `schema.py` | Canonical event schema, source/channel/quality enums, deterministic event IDs/serialization, validation. |
| `availability.py` | Observation availability based on receive time, not source/future time (no-look-ahead-safe foundation). |
| `normalize.py` | Pure source-specific normalizers for Binance, Coinbase, and Polymarket payloads; preserves missing timestamps as flags rather than inventing them. |
| `storage.py` | Raw gzip member archive with serialized appends; SQLite WAL paper schema; buffered snapshot-safe zstd Parquet event store with locks and failed-flush restoration. |
| `ingest.py` | Raw-first ingest: raw frame written before validation/normalization; exact raw frame detection/probe; rejection, duplicate, ignore, and gap accounting. |
| `clock.py` | Periodic unauthenticated NTP offset/RTT checks with threshold logging and unreachable-server handling. |
| `feeds.py` | Public WebSocket clients with heartbeat, stall detection, reconnect/backoff, and exact raw text-frame delivery to handlers. |
| `discovery.py` | Gamma event/market discovery, D1 fee/close precedence validation, raw Gamma archival, market upserts, and subscribable-token selection. |
| `archives.py` | Verified raw archive acquisition from the public dataset manifest; byte-for-byte copy, SHA-256, decompressed line count, provenance manifest, and authenticated-free local cache fallback. |
| `coverage.py` | Daily JSON + Markdown coverage/integrity report and CLI (`python -m crossedge_v2.coverage`). |
| `recorder.py` | Continuous recorder orchestration: feeds, discovery refresh, CLOB resubscription, heartbeats, clock checks, Parquet flush, daily coverage, gap logging, graceful SIGINT/SIGTERM shutdown, atomic run summary, and CLI. |
| `tests_v2/test_no_live_trading.py` | Static CI guard rejecting prohibited live-trading/signing/wallet/credential code, mutating HTTP calls, authenticated hosts, order/trade endpoint paths, credential headers, and unsafe config keys. It includes representative prohibited-snippet self-tests. |

Raw-first invariant: every delivered public frame is archived before canonical acceptance or rejection, so duplicates/invalid messages remain auditable instead of being silently dropped.

## 4. Decisions D1–D7: Phase 1 status

| Decision | Phase 1 implementation status |
|---|---|
| **D1 — Source hierarchy** | **Applied in discovery.** Gamma `feeSchedule` and exact `endDate` (validated against slug epoch + 300 s) are authoritative. Legacy CLOB base-fee fields and CLOB `end_date_iso` are not used in fee/close calculations. Raw Gamma/candidate disagreements and exclusions are retained through raw records/candidate reasons. |
| **D2 — Raw CLOB policy** | **Partially applied.** Raw `BTC_clob` plus available `BTC_rtds` archives were acquired for all approved non-holdout dates under new v2 paths with provenance, SHA-256, byte counts, and decompressed line counts verified against the HF manifest. Labels/book-depth replay derivation is deferred to Phase 2. One requested file (`2026-11-28/BTC_rtds`) is unavailable under public unauthenticated access; see limitations. |
| **D3 — Holdout seal** | **Applied and verified.** `config/holdout.json` remains unchanged with SHA-256 `f1c1efec601f4a8c27203b203c057e76760df82320752b446ac19c2821f1d60e`. Holdout dates `2026-11-01..2026-11-27` are refused fail-closed by config/discovery/archive/coverage paths; no holdout dates were analyzed or acquired. |
| **D4 — Legacy markets** | **Not finalized in Phase 1.** Phase 1 discovery stores conservative settlement metadata (`settlement_model=None`, `provisional_start_ref=0`, `rule_verified=0`); legacy provisional classification and the 60-second Chainlink TWAP start rule will be implemented with Phase 2 settlement work, not silently inferred now. |
| **D5 — Engine B oracle scope** | **Live policy applied; proxy/model work deferred.** Recorder config enforces public-only mode: `chainlink_mode=historical_replay_only_live_unavailable` and `chainlink_live_enabled=false`. No live Chainlink data is claimed, no Binance/Coinbase spot value is substituted as settlement data, and no Engine B TWAP proxy or strike-agreement filter has been implemented yet. |
| **D6 — Sizing & risk policy** | **Deferred to Phase 2.** No sizing, bankroll, executable-order, $50 risk report, or fill simulation code exists in Phase 1. |
| **D7 — B1 model formula** | **Deferred to Phase 2.** No model formulas, calibrations, or PnL/probability statistics were implemented or evaluated in Phase 1. |

## 5. Tests

Command:

```text
.venv/bin/python -m pytest -q
```

Result: **126 passed, 7 xfailed** (all Phase 1 tests pass; the 7 xfails are unchanged legacy baseline tests).

- New Phase 1 test suite: **82 tests collected** under `tests_v2/`.
- Legacy baseline retained unchanged: **44 passed, 7 xfailed**.
- Coverage includes synthetic tests for UTC/holdout/config/schema/availability, normalizers/ingest/storage, clock, feeds/reconnect, discovery/archives, coverage reports/CLI, recorder lifecycle/subscription refresh/graceful shutdown, and the static paper-only guard.
- The static guard is self-tested against representative prohibited snippets (imports, signing/order functions, authenticated hosts, `/order` endpoints, credential headers, and private-key identifiers).

Coverage CLI regression found during live validation was fixed (`storage_paths` import in `coverage.main`) and covered by a new CLI-writes-report test.

## 6. Live public recorder verification

Continuous recorder was run against public unauthenticated endpoints using `config/v2/recorder.json`. Data and reports are under ignored `data/v2/`; historical `data/` was not overwritten/deleted.

### Run 1 — `run-20261219T122017700918Z-1bf50649`

- Start/stop: `2026-12-19T12:20:17.700Z` to `2026-12-19T12:22:00.233Z`
- Frames: Binance 7,693; Coinbase 457; Polymarket 47,072
- Ingest: 55,156 accepted events; 70 rejections (Polymarket duplicate trades); 1 ignored control frame; 0 feed gaps
- Discovery calls: 4; 3 current Gamma markets stored with verified Phase 1 metadata
- Clock check: reachable, max absolute offset 20.84 ms
- Raw archive: 3 files / 55,234 lines
- Graceful shutdown wrote run summary and daily coverage report; coverage status `warning` due to duplicate rejections and quality flags (raw preserved, nothing hidden).

### Run 2 — `run-20261219T122211322972Z-cfed1a35`

- Start/stop: `2026-12-19T12:22:11.322Z` to `2026-12-19T12:25:23.044Z`
- Frames: Binance 22,091; Coinbase 1,038; Polymarket 72,833
- Ingest: 95,890 accepted events; 76 rejections (Polymarket duplicate trades); 1 ignored control frame; 0 feed gaps
- Discovery calls: 6
- Clock checks: 2 reachable, 0 unreachable, max absolute offset 40.23 ms
- Graceful shutdown wrote run summary and refreshed daily coverage report.

### Combined daily coverage snapshot after Run 2 shutdown

Generated at `2026-12-19T12:25:23.147Z` for `2026-12-19`:

- Canonical Parquet events: **151,046** total
  - Sources: Binance 29,784; Coinbase 1,493; Polymarket 119,769
  - Channels: `price_changes` 116,252; `book_ticker` 27,488; `trade` 3,809; `book_snapshot` 2,002; `ticker` 1,493; `tick_size_change` 2
  - Quality: 122,882 `ok`; 28,164 `degraded`; flags: `source_timestamp_missing` 27,488, `out_of_order_source_timestamp` 676
- Raw archive: **3 files, 151,214 lines, 68,053,683 compressed bytes**; corrupt files 0; errors 0
  - Binance: 29,784 lines; Coinbase: 1,495 lines; Polymarket: 119,935 lines
- Feed gaps: 0
- Ingest rejections: 146 duplicate Polymarket trades
- Coverage status: `warning` (expected from raw-preserved duplicate rejections and quality flags; no integrity errors)

Notes on quality flags: Binance `bookTicker` frames contain no exchange timestamp, so `source_timestamp` remains null and is flagged `source_timestamp_missing`; local clock time is never fabricated into source timestamps. A small number of Polymarket messages arrive with non-monotonic exchange timestamps and are flagged `out_of_order_source_timestamp`. Both conditions are recorded rather than silently normalized away.

### Final process

The recorder was restarted after the validated stop with the final committed configuration (`30 s` Parquet flush, batch `5000`) and left running:

- Run ID: `run-20261219T122540380232Z-694d92e6`
- Start: `2026-12-19T12:25:40.380Z`
- PID at report time: `14662` (stored in `data/v2_recorder.pid`)
- Process log: `data/v2_recorder.log`

Reports retained in `data/v2/reports/`:

- `recorder_run_run-20261219T122017700918Z-1bf50649.json`
- `recorder_run_run-20261219T122211322972Z-cfed1a35.json`
- `coverage_2026-12-19.json`
- `coverage_2026-12-19.md`

## 7. Historical raw-archive provenance

Approved non-holdout dates were acquired from `polydata5/polymarket-updown-5m-ws` into `data/v2/raw/archives/polydata5/<date>/`. Each date has an `archive_manifest.json` containing source path/URL, HF fingerprint, expected and verified bytes/lines, retrieval timestamp, SHA-256, and destination. Upstream unauthenticated HF access to the dataset files currently returns `401 GatedRepoError`; no token/credential was used. The public files already present in the local HF cache were used via an unauthenticated local-cache fallback and independently verified against the manifest.

| Date | File | Decompressed bytes | Lines | SHA-256 prefix |
|---|---|---:|---:|---|
| 2026-09-15 | `BTC_clob.jsonl.gz` | 3,411,906,414 | 39,536,503 | `9211c05cb9e76eda` |
| 2026-09-15 | `BTC_rtds.jsonl.gz` | 10,097,619 | 251,232 | `65f020cef2ca6c91` |
| 2026-09-16 | `BTC_clob.jsonl.gz` | 3,589,589,570 | 41,817,686 | `2e3b76e92a5a9ff4` |
| 2026-09-16 | `BTC_rtds.jsonl.gz` | 10,068,194 | 249,791 | `6254a1eaee493fbd` |
| 2026-09-17 | `BTC_clob.jsonl.gz` | 3,648,055,630 | 42,668,019 | `45f1f77e5fc7774d` |
| 2026-09-17 | `BTC_rtds.jsonl.gz` | 10,075,921 | 252,326 | `9fab2f20f72ea9a6` |
| 2026-09-18 | `BTC_clob.jsonl.gz` | 3,898,811,310 | 45,745,421 | `9ce7dcee05412c1f` |
| 2026-09-18 | `BTC_rtds.jsonl.gz` | 10,107,573 | 252,388 | `16b83b6dffde1f33` |
| 2026-09-19 | `BTC_clob.jsonl.gz` | 2,780,490,797 | 32,648,258 | `fb3a2e41bb8f44a0` |
| 2026-09-19 | `BTC_rtds.jsonl.gz` | 9,984,402 | 252,829 | `44ef75a5249c485d` |
| 2026-11-28 | `BTC_clob.jsonl.gz` | 2,830,203,917 | 32,949,164 | `67c6cf04019409ea` |

All 11 acquired files match manifest byte sizes and decompressed line counts and are readable raw gzip records. Full SHA-256 values are stored in each date's `archive_manifest.json`. No holdout date archive was accessed. Total archive footprint is approximately 19 GiB.

## 8. Known limitations and deferred work

1. **Unavailable public file:** `2026-11-28/BTC_rtds.jsonl.gz` is not present in the local public cache and the upstream dataset requires authentication (`401 GatedRepoError`) for that file. It was not acquired, substituted, or fetched with credentials. This is recorded as a Phase 1 data-availability limitation; the approved `2026-11-28/BTC_clob` was acquired and verified.
2. **Live Chainlink:** no public live Chainlink TWAP stream is used. The recorder explicitly runs in `historical_replay_only_live_unavailable` mode with live enabled false; live Chainlink/settlement observations are unavailable, not fabricated, and no spot feed is substituted.
3. **D2 label/book-depth replay:** raw archives are acquired and integrity-verified; parsing labels, fee applicability, and book-depth reconstruction from those raw files is Phase 2 replay work.
4. **D4/D6/D7 and all modeling/statistics:** legacy settlement classification, executable sizing/risk reports, model formulas, calibration, PnL/probability statistics, trade-direction inference, lead-lag/model statistics, fill simulation, and holdout split logic remain unimplemented by design pending Phase 2 approval and synthetic-tests-first check-ins.
5. **Binance timestamp coverage:** `bookTicker` exchange messages have no venue timestamp; these canonical records are deliberately flagged/degraded rather than stamped with synthetic timestamps.
6. **Coverage status `warning`:** the live coverage report reflects real duplicate rejections and quality flags, with zero corrupt raw files and zero feed gaps; it is not silently promoted to clean.

## 9. Phase 2 approval request

Phase 1 stops here. No Phase 2 code or analysis has been started. On approval, the next work is the shared Phase 2 foundation (settlement/fee/label and replay semantics per D1–D5, with synthetic tests written first), followed by explicit check-ins before implementing any critical Phase 2 module listed above.
