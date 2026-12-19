# CrossEdge v2.0 — Full-Day Training Evaluation (Phase 3 follow-up)

**Mode:** paper-only research. No live orders, signing, wallets, credentials, authenticated endpoints, or live fallback.

**Holdout:** `2026-11-01..27` remains sealed and was not read. `config/holdout.json` SHA-256 is checked as `f1c1efec601f4a8c27203b203c057e76760df82320752b446ac19c2821f1d60e`.

## 1. Scope

Full-day replay of the five approved training dates `2026-09-15..19` from the verified public archives. `2026-11-28` remains CLOB-only because `BTC_rtds` is unavailable; no RTDS-dependent check is run for it and no spot feed is substituted for Chainlink.

Each day streams the complete `BTC_clob.jsonl.gz` archive through the holdout guard, reconstructs the aggregate book, settles the day's 5-minute windows from archived Chainlink RTDS observations, and captures 60/30/10-second decision snapshots with:

- the causal feature snapshot,
- two-sided top-of-book and stored depth,
- trades during the following 30-second maker lifetime,
- a one-second mid series for post-fill markouts.

## 2. Chronological split and calibration

- Split: `2026-09-15..17` train, `2026-09-18` validation, `2026-09-19` final test. Day boundaries exceed the 60-second settlement window, so overlapping outcome windows are purged by construction.
- Engine A ladder: A0 midpoint, A1 B1, A2 momentum logistic, A3 mean-reversion logistic, A4 hybrid meta-model. Models update strictly in event-time order; a step is selected only by validation log loss/Brier, then the final test is evaluated once.
- Engine B tails: Gaussian B1, volatility multipliers 1.25/1.5, Student-t 6/10. Selected by validation log loss/Brier.
- Platt calibration is fit on earlier days only. Tail buckets report count, mean probability, empirical win rate, and Wilson lower bound.
- Fill probability is a causal proxy from past 60-second traded volume and current queue ahead, then Platt-calibrated on earlier days. Both raw and calibrated Brier scores are reported.

## 3. Execution and risk

- Conservative queue model is primary. Queue position is unobservable and every queue-dependent result is labelled uncertain.
- 500 ms latency is the primary scenario; it is an assumption, not a measured venue latency.
- Maker rebates are zero in the base case.
- A single price touch never fills under the conservative model.
- The 1-share unit-edge table is independent of executable size. The separate `$50` risk report enforces the fetched per-market tick/minimum and the 1%/4%/2%/5% caps; non-executable orders are logged, never resized.
- Public spot-TWAP proxy runs are a model input only and never a settlement source.

## 4. Known limitations

1. The pre-registered positive-edge gate needs at least 400 effective fills and 10 independent final-test days. One final-test day cannot produce a positive verdict; `INSUFFICIENT_EVIDENCE` is the only admissible outcome in that case.
2. Settlement windows with Chainlink gaps above the configured 2-second limit are excluded, not interpolated.
3. One-sided books in extreme-price markets are skipped.
4. The `$50` executable report is a risk-capacity report, not proof of live realizability.
5. The full-day runner is bounded to the approved training dates; no holdout analysis is performed.

## 5. Results

Full-day collection across the five approved dates produced **746 snapshot records** from **952 Chainlink-settled 5-minute windows** over roughly **202.4 million CLOB messages**. Every settled window in this historical sample classified as the `legacy_provisional` stratum; no `verified`-stratum outcome was available in training. Provisional results are therefore reported separately and are not a verified headline claim.

| Date | Snapshot records | Settled windows | Incomplete windows | CLOB messages |
|---|---:|---:|---:|---:|
| 2026-09-15 | 159 | 190 | 98 | 39,536,203 |
| 2026-09-16 | 128 | 174 | 114 | 41,817,380 |
| 2026-09-17 | 137 | 189 | 99 | 42,667,720 |
| 2026-09-18 | 112 | 194 | 94 | 45,745,123 |
| 2026-09-19 | 210 | 205 | 83 | 32,647,960 |

### Probability quality

- Engine A ladder selected **A0** (Polymarket midpoint): validation Brier/log loss `0.1062 / 0.3580`; final-test raw `0.1385 / 0.4030`, Platt-calibrated `0.1415 / 0.4152`. A1-A4 all failed to improve validation log loss and Brier over the incumbent.
- Engine B selected **volatility multiplier 1.5**: validation Brier/log loss `0.1736 / 2.3006`; final-test raw `0.2477 / 3.9910`, Platt-calibrated `0.2096 / 0.6202`. All five tail variants were poorly calibrated in raw B1 form; Platt calibration materially improved B's Brier/log loss.
- Tail buckets are in the data report. B's raw test probabilities are overconfident at both tails.

### Fill-probability calibration

The causal fill proxy was Platt-calibrated on earlier days. Calibration was **trusted** because validation Brier improved from `0.7479` to `0.1607`; final-test Brier improved from `0.5038` to `0.1042`. Observed maker fill rates were `0.25` (validation) and `0.157` (final test).

### Paper fills and markouts

| Engine / role | Orders | Filled | Net PnL (USD) | +1s markout | +5s markout | +30s markout | Settlement markout | Adverse share |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A maker | 0 | 0 | 0.00 | - | - | - | - | - |
| A taker | 0 | 0 | 0.00 | - | - | - | - | - |
| B maker | 21 | 5 | -1.17 | -0.0264 | +0.0417 | n/a | -0.0540 | 1.00 |
| B taker | 21 | 21 | -0.61 | -0.0220 | -0.0414 | -0.0100 | -0.0052 | 1.00 |

A diagnostic all-snapshot execution (not gated decisions) shows the same adverse-selection signature: maker `210` orders / `32` filled / `-24.00` USD net with +1s `-0.1882`, +5s `-0.1666`, settlement `-0.1513`, adverse share `0.9375`; taker `210` / `210` filled / `-138.98` USD net with +1s `-0.0895`, +5s `-0.1015`, +30s `-0.1626`, settlement `-0.1314`, adverse share `0.8810`. Positive +30s maker markouts are not treated as evidence against the negative settlement and +1s/+5s markouts.

### Verdicts

- Engine A: **`INSUFFICIENT_EVIDENCE`** (zero final-test fills).
- Engine B: **`INSUFFICIENT_EVIDENCE`** (the final test has one day block, below the pre-registered ten-day gate).
- Head-to-head A vs B: **neither**. A one-day bootstrap has a degenerate interval and may not name a winner.

### 1-share unit-edge and $50 executable risk report

The dual-track sizing report contains **420 candidate intents**: 8 were risk-capacity eligible and 412 were non-executable (`per_order_cap_exceeded` 327, `max_concurrent_exposure_exceeded` 404). Final paper exposure state was `1.9984` USD against the `2.00` USD concurrent cap. The 1-share unit-edge table is in `data/v2/reports/phase3_full_sizing/unit_edge.csv`; the `$50` rows are in `executable_risk.csv`, with the full report in `sizing_report.json`/`.md`. These are risk-capacity results, not claims that a live `$50` account could realize the fills.

The complete machine-readable and human-readable output is `data/v2/reports/phase3_full_training_replay.json` and `data/v2/reports/phase3_full_training_replay.md`.

