# CrossEdge v2.0 — Phase 2 Report

**Date:** 2026-12-19 UTC  
**Status:** Phase 2 implementation complete; waiting for approval before Phase 3  
**Paper-only:** yes — no live orders, signing, wallets, credentials, authenticated endpoints, live fallback, or order-submission code/config

## 1. Scope and approval gate

Phase 2 implements the shared paper-only settlement, metadata/fee, sizing/risk, continuous B1 pricer, and archived-replay foundation specified in `docs/MASTER_SPEC_V2.md` and `docs/PREREGISTRATION.md` decisions D1–D7.

All new work lives under `src/crossedge_v2/`, `tests_v2/`, `config/v2/`, and `docs/`. Legacy `recorder/`, `ingest/`, `analysis/`, `dashboard/`, `tests/`, existing Phase 1 files/config, historical `data/`, and `config/holdout.json` were not modified. The live paper recorder was not stopped, restarted, or disturbed.

Phase 2 stops here for approval. No Phase 3 work (fill simulation, PnL/probability statistics on real data, trade-direction inference, lead-lag/model statistics, calibration, or train/holdout splitting) has been started.

## 2. Implemented modules and config

| Module | Phase 2 responsibility |
|---|---|
| `src/crossedge_v2/settlement.py` | Shared configurable settlement engine: strict config loading, reference-source enforcement (`chainlink_btc_usd`, `chainlink_twap60`, `chainlink_twap30` only; no Binance/Coinbase substitution), opening/closing 60-second window reconstruction, boundary/gap completeness checks, non-reference observation exclusion, equal/conflicting duplicate handling, out-of-order accounting, Rollover/no-leakage handling, `spot_at_close` support, provisional D4 legacy handling, separate strata summary, deterministic settlement IDs and record serialization. |
| `src/crossedge_v2/metadata.py` | Explicit outcome-label token-mapping validation, Gamma-authoritative per-market fee/tick/minimum metadata service, power-of-two fee rejection and 5-decimal fee rounding, conservative tick rounding (BUY floor, SELL ceil), D4 rule classification (`verified`, `legacy_provisional`, `unsupported`), raw Gamma/CLOB preservation, and disagreement logging for CLOB legacy base-fee fields, `end_date_iso`, minimum size, and tick size without using them. |
| `src/crossedge_v2/sizing.py` | D6 dual-track report: 1-share unit-edge research table independent of executable size, plus a separate `$50` executable-size risk report using fetched per-market tick/minimum/taker fee. Logs every non-executable order with explicit reasons; enforces `$0.50` per-order cap (1%), `$2.00` concurrent exposure cap (4%), `$1.00` daily loss cap (2%), and `$2.50` weekly drawdown cap (5%). No silent resizing; no fill/PnL simulation. Writes JSON, CSV, and Markdown. |
| `src/crossedge_v2/b1.py` | D7 continuous B1 fair-value pricer using arithmetic z rather than the legacy log shortcut. In-window `tau <= 60`: `mean=(A+S_t*tau)/60`, `variance=(sigma_s*S_t)^2*tau^3/10800`. Pre-window `tau > 60`: `mean=S_t`, `variance=(sigma_s*S_t)^2*(tau-40)`. `p=Phi((mean-K)/sqrt(variance))`, with deterministic equality handling when variance is zero and rejection of invalid/non-causal inputs. Explicit observed integral `A`; must be zero when `tau > 60`. |
| `src/crossedge_v2/replay.py` | Paper-only archive replay foundation: holdout guard before path/read, verified archive-availability audit, missing-RTDS scoping, raw-envelope reader with control-frame handling, CLOB book/price-change/trade replay with list-frame flattening, L2 book state, RTDS topic-to-Channelink-channel mapping with distinct payload/message/reference receive timestamps, skipped control/error/subscribe frames, and receive-time availability filtering. |
| `src/crossedge_v2/storage.py` | Added `SQLiteStore.record_settlement()` persistence for the shared settlement result records; existing schema/tables reused. |
| `config/v2/settlement.json` | Strict settlement engine configuration (model, reference source, windows, tolerances, verified flags). |
| `config/v2/metadata.json` | Strict public Gamma URL and Chainlink TWAP-60 stream metadata configuration; no credential keys. |
| `config/v2/risk.json` | Strict `$50` bankroll and 1%/4%/2%/5% risk-cap configuration. |

## 3. Decision implementation status

| Decision | Phase 2 status |
|---|---|
| **D1 — Source hierarchy** | Applied in `metadata.py`. Gamma `feeSchedule` and exact `endDate` (validated against slug epoch + 300 s) are authoritative. CLOB legacy base-fee fields and `end_date_iso` are preserved in raw payloads, logged as disagreements, and marked `used_for_calculation=False`. |
| **D2 — Raw CLOB policy** | Applied in `replay.py` plus an actual verified-archive audit (Section 5). Raw CLOB frames are flattened from string/list payloads; snapshot and delta book reconstruction works on synthetic fixtures and sampled real archive frames. |
| **D3 — Holdout seal** | Preserved. `config/holdout.json` SHA-256 remains `f1c1efec601f4a8c27203b203c057e76760df82320752b446ac19c2821f1d60e`. Replay/audit/read functions call the holdout guard before opening paths; holdout dates were not accessed. |
| **D4 — Legacy markets** | Implemented. Legacy markets are classified with `provisional_start_ref=True`, `rule_verified=False`, 60-second Chainlink TWAP start reference, equality resolves Up (`W_T >= K`). They are admitted for training via config, never count as verified outcomes, and report separately in the `legacy_provisional` stratum. |
| **D5 — Engine B oracle scope** | Preserved. Only Chainlink channels are accepted for settlement/reference observations; missing/incomplete/non-reference data fails closed as incomplete/invalid. No Binance or Coinbase spot substitution or live Chainlink fallback exists. |
| **D6 — Sizing & risk policy** | Implemented in `sizing.py`. Unit-edge 1-share rows are separate from executable-size risk rows. Fetched per-market tick/minimum/fees are enforced (`5` shares / `0.01` observed in test fixtures, never a universal hardcode); below-minimum and cap-exceeded orders are logged and not adjusted. Cap fractions and `$50` bankroll come from `config/v2/risk.json`. |
| **D7 — B1 model formula** | Implemented in `b1.py` with continuous-time synchronized Monte Carlo verification described in Section 4. No legacy `analysis/twap_model.py` log shortcut is used. |

## 4. Tests and verification

Command:

```text
PYTHONPATH=src .venv/bin/python -m pytest -q
```

Result: **167 passed, 7 xfailed** (the 7 xfails are the unchanged pre-existing legacy baseline xfails).

- Phase 1 baseline before Phase 2: **126 passed, 7 xfailed**.
- New Phase 2 synthetic tests written first under `tests_v2/`: **41 net additional passing tests** across:
  - `tests_v2/test_b1_pricer.py` — formula regions, continuity at 60 seconds, arithmetic z vs legacy log difference, deterministic variance-zero equality, invalid-input rejection, and synchronized Monte Carlo across tau grid `{300,240,180,120,60,30,10,1}` × z levels `{-2,-0.5,-0.01,0,0.01,0.5,2}` at `N=40,000` each (56 cases). Each case matches the closed form within 3 MC standard errors, including near-zero `ln(m/K)` cases. Explicit observed-integral setups ensure the 60-second boundary is continuous.
  - `tests_v2/test_settlement.py` — strict config, equality Up/down, `spot_at_close`, missing/partial windows, non-reference source exclusion, future observation exclusion, duplicate/conflict/out-of-order handling, UTC day boundary and back-to-back rollover no-leakage, D4 provisional admission/blocking/unverified cases, model/lookback mismatch, stratified summary, and SQLite persistence.
  - `tests_v2/test_metadata.py` — outcome-label token mapping, fee parsing/formula/rounding/roles/exponent policy, Gamma-authoritative parsing and four CLOB disagreement sources, D4 legacy metadata and record/settlement conversion, close/token/fee/tick/minimum fail-closed cases, public GET-only per-market metadata service with per-market values, and strict config loading.
  - `tests_v2/test_sizing.py` — risk config/caps, fetched tick rounding, dual-track unit vs executable report, file/CSV/Markdown output, below-minimum logging without resizing, per-order/concurrent/daily/weekly caps, per-market tick/min/taker fee differences, and unverified/missing metadata blocking.
  - `tests_v2/test_replay.py` — archive audit availability and `2026-11-28` RTDS-only exclusion, unverified/tampered manifest failures, holdout refusal before path creation, raw envelope/control skipping, CLOB list flattening/book replay snapshot/deltas/trades, invalid side failure, RTDS channel mapping/timestamp separation/subscribe/error skipping, receive-time availability filter, and malformed update failure.
- Static paper-only guard (`tests_v2/test_no_live_trading.py`) passes against all new modules/configs, including its representative prohibited-snippet self-tests.
- No test was edited to make an incorrect implementation pass; setup errors discovered in the newly authored synthetic tests were corrected and noted during development.

## 5. Actual archive audit and replay smoke check

Ran `audit_archive_availability()` against `data/v2/raw/archives/polydata5/` for approved non-holdout dates `2026-09-15..19` and `2026-11-28`. Report retained at ignored `data/v2/reports/phase2_archive_audit.json`.

| Date | `BTC_clob` active | `BTC_rtds` active | RTDS-dependent checks |
|---|---|---|---|
| 2026-09-15 | yes | yes | enabled |
| 2026-09-16 | yes | yes | enabled |
| 2026-09-17 | yes | yes | enabled |
| 2026-09-18 | yes | yes | enabled |
| 2026-09-19 | yes | yes | enabled |
| 2026-11-28 | **yes** | **no** | **excluded for this date only** |

Audit conclusions:

- `clob_active_dates = ("2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18", "2026-09-19", "2026-11-28")`.
- `excluded_from_rtds_dependent_checks = ("2026-11-28",)` due to `missing_from_manifest` for `BTC_rtds`.
- No authenticated fetch, credential use, or feed substitution was performed. `2026-11-28` CLOB remains active while only RTDS-dependent checks are excluded.

Bounded real-archive smoke checks (without scanning multi-GB archives completely):

- Read and parsed the first envelopes of `2026-09-15/BTC_clob.jsonl.gz`, `2026-09-15/BTC_rtds.jsonl.gz`, and `2026-11-28/BTC_clob.jsonl.gz`.
- Applied the first **200** CLOB replay messages from `2026-09-15` successfully to `ReplayBookState` (`200` applied, `0` unhandled).
- Parsed the first **10** RTDS observations from `2026-09-15`, yielding the three expected Chainlink channels (`chainlink_btc_usd`, `chainlink_twap60`, `chainlink_twap30`) with distinct payload/message/receive timestamps and BTC/USD values.
- Full multi-GB archive replay/backtest execution is intentionally deferred until approved; this phase verifies the foundation and parsers.

## 6. Live environment and preservation checks

- Live paper recorder process remained running undisturbed throughout: **PID 14662**, command `python -m crossedge_v2.recorder --config config/v2/recorder.json` (verified after implementation and tests).
- `data/v2_recorder.pid` / `data/v2_recorder.log` and live paper recorder data were not modified by Phase 2 work.
- `config/holdout.json` SHA-256 verified before commit: `f1c1efec601f4a8c27203b203c057e76760df82320752b446ac19c2821f1d60e`.
- Legacy directories/config/tests/historical `data/` untouched.

## 7. Known limitations and deferred work

1. **Missing `2026-11-28/BTC_rtds`:** remains unavailable under public unauthenticated access; Phase 2 explicitly excludes only RTDS-dependent checks for that date while keeping CLOB active. No authenticated fetch or substitution was attempted.
2. **Live Chainlink:** not used; settlement/replay relies on verified archived/pre-recorded Chainlink channels or synthetic fixtures. Missing reference windows fail closed.
3. **Paper risk capacity only:** the executable-size report models conservative tick rounding, fetched minimums/fees, and cap state. It does not simulate fills, queue position, slippage, PnL, or live realizability; daily loss and weekly drawdown are caller-supplied state until a future approved phase.
4. **Full archive replay scale:** archive audit checks manifest/file integrity metadata and sampled parsing; full historical replay across all days/markets is not run in this phase.
5. **Deferred modeling:** real-data calibration, PnL/probability statistics, trade-direction inference, lead-lag/model statistics, fill simulation, and train/holdout split logic remain unimplemented by design pending approval.
6. **Phase 1 warnings:** the live paper recorder's quality flags/duplicate rejections noted in `docs/PHASE1_REPORT.md` remain expected raw-preserved behavior, not Phase 2 defects.

## 8. Phase 2 approval request

Phase 2 is complete, tested, documented, and ready to commit. Work stops here for approval before starting Phase 3 or any work involving holdout data.
