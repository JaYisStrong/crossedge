# CrossEdge v2.0 — Phase 3 Report

**Date:** 2026-12-19 UTC  
**Status:** Phase 3 implementation complete; waiting for approval before any holdout access  
**Paper-only:** yes — no live orders, signing, wallets, credentials, authenticated endpoints, live fallback, or order-submission code/config

## 1. Scope and approval gate

Phase 3 implements the shared causal feature layer, independent paper broker instances, Engine A selective execution, Engine B late-window B1 sniper, the identical-condition evaluator, and a bounded replay runner over the approved training dates.

The sealed holdout `2026-11-01..27` was not read. `config/holdout.json` SHA-256 remains `f1c1efec601f4a8c27203b203c057e76760df82320752b446ac19c2821f1d60e`. The live paper recorder remained running undisturbed.

All new work lives under `src/crossedge_v2/`, `tests_v2/`, `config/v2/`, and `docs/`. Legacy `recorder/`, `ingest/`, `analysis/`, `dashboard/`, `tests/`, existing Phase 1/2 files, historical `data/`, and the holdout config were not modified. The only existing-module changes are additive replay capabilities: range-bounded raw-envelope reading and `tick_size_change` book metadata handling.

## 2. Inspected before implementation

- `docs/MASTER_SPEC_V2.md` §§6–15 (features, Engines A/B, broker, risk, evaluator, validation, testing, reporting).
- `docs/PREREGISTRATION.md` D1–D7, frozen thresholds, minimum-evidence gates, kill criteria, and configuration-count budgets.
- `docs/FACT_REGISTER.md` and `docs/ISSUES.md` for queue-position, latency, settlement, and metadata constraints.
- Phase 1/2 modules already present: `replay.py`, `settlement.py`, `metadata.py`, `b1.py`, `sizing.py`, `holdout.py`, `storage.py`, plus `config/v2/` and `tests_v2/`.
- Verified archive manifests for `2026-09-15..19` and `2026-11-28`; no holdout directory was listed or opened.

## 3. Implemented modules and config

| Module | Phase 3 responsibility |
|---|---|
| `src/crossedge_v2/features.py` | Causal shared feature layer over spot, book, and trade events using only observations received at or before the snapshot time. Log returns over configured windows, EWMA/realized volatility with explicit per-second and remaining-horizon units, EMA deviation, rolling std/z-score, reversal frequency, volatility-adjusted distance, multi-level OBI, book age/update frequency/depth changes, trade-flow imbalance with explicit aggressor estimation, phase/time/settlement fields, B1 fair value, feed age/source delay, Binance-vs-Chainlink disagreement, availability flags, and DATA_INVALID critical reasons. Settlement (`chainlink_*`) and proxy-shadow roles are separate; the proxy can never be reported as Chainlink or used to settle. |
| `src/crossedge_v2/broker.py` | Independent per-engine paper broker: post-only validation, fetched tick/minimum checks, GTC/GTD-style expiry, cancel/reprice history, latency to arrival, partial fills, optimistic/base/conservative queue models, queue-ahead estimation, cancellation uncertainty, trade-through rules, fees, taker depth walking with a top-level fraction cap, position/cost-basis/cash accounting, settlement PnL, and +1s/+5s/+30s/settlement markouts. Queue position is always labelled unobservable/uncertain; a single price touch never fills under the conservative model; rebates are zero in the base case. |
| `src/crossedge_v2/decisions.py` | Shared decision record with deterministic ID, probabilities, fair values, theoretical/execution-adjusted edges, fees, slippage, adverse-selection estimate, gate map, machine-readable rejection reasons, assumptions, model step, and JSON serialization. Token/market quote views, calibration gate, and Wilson lower bound live here. |
| `src/crossedge_v2/engine_b.py` | Late-window B1 sniper: 10–60 second window with a hard final-five-second exclusion, `|z|` gate, configurable Gaussian/volatility-multiplier/Student-t tail handling, settlement-feed or strict proxy strike-agreement gate, calibration lower-bound gate, depth/spread/price/edge gates, no conflicting order, and full rejection logging. Proxy use adds `proxy_shadow_model_input` and never removes the “proxy is not settlement” separation. |
| `src/crossedge_v2/engine_a.py` | Selective execution across A0 (market midpoint), A1 (B1), A2 (trained momentum logistic), A3 (trained mean-reversion logistic), and A4 (trained hybrid meta-model). `ChronologicalLogistic` refuses out-of-order updates so future labels cannot enter past predictions. Missing models are never silently downgraded. Maker-first quoting uses tick rounding, post-only checks, inventory skew, conservative fill probability, fees, and adverse selection; taker is a separate cost benchmark. |
| `src/crossedge_v2/evaluator.py` | The referee. Refuses non-identical fee/fill/latency/queue/settlement/model-input conditions or different windows/outcomes. Reports Brier, log loss, ECE/reliability, gross/net PnL, per-share/per-fill/per-market net, fill rate, fill-conditioned EV, markouts and adverse-selection share, drawdown, win rate, average win/loss and payoff asymmetry, one-sided vs paired fills, effective sample size, day-block bootstrap CI, per-engine verdict, head-to-head Brier CI, and configuration-count disclosure. Conservative results come first. |
| `src/crossedge_v2/training_replay.py` | Approved-date-only bounded replay. Enforces the holdout guard before any path access, accepts only the six approved dates, runs full settlement/engine/evaluator work on `2026-09-15..19`, and runs CLOB-only book checks on `2026-11-28` with RTDS-dependent checks explicitly excluded. Writes JSON and Markdown reports. |
| `src/crossedge_v2/validated_config.py` | Strict dataclass JSON loading that rejects unknown keys rather than silently falling back to defaults. |
| `src/crossedge_v2/replay.py` (additive) | Half-open receive-time range replay that skips out-of-range lines cheaply, plus `tick_size_change` metadata handling without treating it as depth. |
| `config/v2/features.json` | Validated feature windows, EWMA decay, phase boundaries, freshness, OBI depth, and closing-window settings. |
| `config/v2/broker.json` | Validated conservative-primary queue/latency assumptions, tick/minimum, lifetime, and paper exposure settings. |
| `config/v2/engine_a.json` | Validated A1 default, edge/size/freshness/disagreement gates, maker margin/skew, and calibration settings. |
| `config/v2/engine_b.json` | Validated B time/`|z|`/edge/depth/spread gates, tail mode, calibration, taker execution, and cost assumptions. |
| `config/v2/evaluator.json` | Validated bootstrap iterations/seed/confidence, minimum sample gates, ECE bins, and A/B configuration budgets. |

## 4. Tests written before implementation

Synthetic tests were authored first for every critical-task category named in the project rules:

- **Fill simulator:** `tests_v2/test_broker.py` covers latency-before-arrival, queue-ahead consumption, conservative “touch is not a fill”, optimistic diagnostic labelling, partial fills, cancel/reprice/expiry, post-only/tick/minimum rejection, taker depth walking and fee checks, independent broker instances, adverse-selection markouts, and position/settlement PnL.
- **PnL/probability statistics:** `tests_v2/test_evaluator.py` covers exact Brier/log loss inputs, ECE range, net/gross PnL, per-share/per-fill/per-market values, drawdown, win rate, payoff asymmetry, markout means, adverse-selection share, effective sample size, day-block bootstrap output, all four verdict classes, and statistically supported vs “neither” head-to-head conclusions.
- **Trade-direction inference:** `tests_v2/test_features.py` covers ask/bid aggressor inference, estimated labels, inside-spread fallback, and flow imbalance.
- **Lead-lag/model statistics:** `tests_v2/test_engines.py` covers Engine B gates/tail handling/Student-t CDF, Engine A ladder selection and disagreement blocks, and chronological logistic updates that cannot consume future labels or unordered rows.
- **Train/holdout split logic:** `tests_v2/test_training_replay.py` proves holdout dates fail through the sealed guard, unapproved non-holdout dates are refused, and `2026-11-28` excludes only RTDS-dependent checks.
- **Causality/no look-ahead:** `tests_v2/test_features.py` recomputes snapshots after appending future events and on truncated histories and requires byte-for-byte identical feature payloads.
- **Config/integration:** `tests_v2/test_phase3_config.py` validates every Phase 3 config and unknown-key/invalid-value rejection; `tests_v2/test_replay.py` adds range replay and tick-size-change coverage.

No test was weakened to make an implementation pass. Setup errors found in the newly authored tests (for example, a mis-specified book helper call or an incorrect markout aggregation expectation) were corrected while preserving the intended assertion.

## 5. Test result

Command:

```text
PYTHONPATH=src .venv/bin/python -m pytest -q
```

Result: **203 passed, 7 xfailed** (the 7 xfails are the unchanged pre-existing legacy baseline xfails).

- Phase 2 baseline: 167 passed, 7 xfailed.
- Phase 3 adds **36 net passing tests**.
- The static paper-only guard passes against all new modules and configs, including its representative prohibited-snippet self-tests.
- No live-trading, signing, wallet, credential, or order-submission path was added.

## 6. Bounded real training-date replay

Command (writes only to ignored `data/v2/reports/`):

```text
PYTHONPATH=src .venv/bin/python -c "from crossedge_v2.training_replay import run_training_replay; run_training_replay('.')"
```

Scope: `01:00–01:10 UTC` on each approved date (two 5-minute markets), snapshots at 60/30/10 seconds remaining, 500 ms conservative latency, conservative queue model, zero rebate, per-market Gamma fees. Public Gamma metadata for the two sampled windows per day was cached under ignored `data/v2/metadata/gamma_events/`; no authenticated access was used. Report: `data/v2/reports/phase3_training_replay.json` and `.md`.

| Date | Mode | CLOB messages | Markets settled / incomplete | Engine predictions A / B | Notes |
|---|---|---:|---|---|---|
| 2026-09-15 | full | 191,061 | 0 / 2 | 0 / 0 | Chainlink opening/closing windows incomplete under the 2 s gap rule. |
| 2026-09-16 | full | 377,171 | 0 / 2 | 0 / 0 | Same; one closing and one strike window incomplete. |
| 2026-09-17 | full | 182,674 | 2 / 0 | 0 / 0 | Books were one-sided at the sampled times (extreme prices), so no two-sided quote existed. |
| 2026-09-18 | full | 341,667 | 2 / 0 | 2 / 2 | Only date with two-sided books at two sampled snapshots. |
| 2026-09-19 | full | 386,516 | 1 / 1 | 0 / 0 | One strike window incomplete; the settled market had no usable two-sided snapshot. |
| 2026-11-28 | **CLOB-only** | 169,486 | RTDS checks excluded | not run | 3 markets, 6 tokens, 0 crossed books at the end. `BTC_rtds` is unavailable; only RTDS-dependent checks are excluded. |

### Evaluation

- Predictions: 2 per engine, all on settled windows.
- Paper fills: 0. Both engines correctly stopped at mandatory gates (no calibration sample of 100 tail-bucket observations exists in this bounded sample; Engine A also has no conservative fill probability).
- Brier score: `7.554799329311146e-06` for both engines on the two predictions.
- Verdicts: `INSUFFICIENT_EVIDENCE` for both A and B. This is the required result for an insufficient sample, never a soft positive.
- Head-to-head: `neither`; the Brier difference CI is `[0.0, 0.0]` because A1 and B1 produced the same probability at the sampled snapshot.

This run validates the approved-date pipeline, holdout guard, CLOB-only exclusion, metadata mapping, Chainlink settlement separation, engine decision logging, and evaluator on real archives. It is **not** a headline edge estimate and does not satisfy the pre-registered 5-day/400-fill evidence gates.

## 7. Holdout, live process, and preservation checks

- Holdout config SHA-256: `f1c1efec601f4a8c27203b203c057e76760df82320752b446ac19c2821f1d60e`.
- No holdout archive directory or holdout date was opened, listed, or replayed.
- Live paper recorder PID 14662 was left running undisturbed.
- No legacy source, test, config, or historical data file was deleted or rewritten.

## 8. Known limitations

1. **Bounded sample:** the real replay covers 10 minutes per date, not full days. Settlement incompleteness and one-sided books limit usable snapshots to one date.
2. **No calibration evidence:** no tail bucket has the pre-registered 100 observations, so both engines emit NO_TRADE and no paper fills are created in the real run.
3. **Queue position is unobservable:** every queue-dependent result is marked uncertain; conservative fills are the primary reported model.
4. **Latency is a scenario:** 500 ms is an assumption, not a measured venue latency.
5. **Proxy shadow not run on archives:** the public archives contain CLOB and RTDS only, not Binance/Coinbase spot. The proxy path is covered by synthetic tests and remains a model input that never settles.
6. **`2026-11-28` RTDS:** `BTC_rtds` is unavailable under public unauthenticated access. Only RTDS-dependent checks are excluded; CLOB checks remain active and no feed substitution is made.
7. **Legacy/provisional strata:** settlement results are reported by stratum; verified and provisional outcomes are never silently pooled.
8. **Full-scale replay:** a full-day, all-market replay is deferred; the runner is bounded and reproducible.

## 9. Phase 3 approval request

Phase 3 is complete, tested, documented, and ready to commit. Work stops here for approval before any holdout access or final-test analysis.

## 10. Full-day training follow-up (2026-12-19 UTC)

After Phase 3 approval, the approved training dates were replayed in full rather than as the 10-minute smoke slice. All five `2026-09-15..19` archives were streamed through the sealed holdout guard; `2026-11-28` remained CLOB-only and no RTDS-dependent check ran for it. The full-day run produced 746 snapshot records from 952 Chainlink-settled windows over ~202.4 million CLOB messages.

Results are documented in `docs/PHASE3_FULL_TRAINING.md` and the generated report `data/v2/reports/phase3_full_training_replay.md`/`.json`. Engine A selected A0 and Engine B selected the 1.5 volatility-multiplier tail variant on validation probability quality. Both engines received `INSUFFICIENT_EVIDENCE` on the one-day final test, and the head-to-head is `neither`; no winner may be named from one day block. Maker and taker markouts were predominantly adverse. The `$50` dual-track sizing report logs 420 candidate intents, 8 risk-capacity eligible and 412 non-executable.

No holdout date or holdout data was accessed. `config/holdout.json` remained unchanged and the live recorder PID 14662 remained running.
