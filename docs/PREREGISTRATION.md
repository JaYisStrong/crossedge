# CrossEdge v2.0 Pre-Registration

- **Version:** 1.0 (Phase 1 decision freeze)
- **Recorded (UTC):** 2026-12-19T11:50:17Z
- **Controlling spec:** `docs/MASTER_SPEC_V2.md` Sections 1.4 and 11–12
- **Mode:** paper-only research; public unauthenticated data only
- **Status:** the seven Phase 0 decisions below are frozen before any final-test access. Changing them after final-test results exist is prohibited; any later change must be appended and dated. The sealed holdout was not read when this version was written.
- **Unverified assumptions in force:** live real-time Chainlink/TWAP streaming is unavailable under public-only constraints (historical archived Chainlink observations only for settlement); queue position is unobservable and every queue-dependent result is `uncertain`; real order-matching latency is unknown and only scenario assumptions are used; maker rebates are excluded from the base case (`rebate = 0`); legacy markets use a provisional start-reference rule as stated in Decision 4.

## 1. Approved Phase 0 decisions (frozen)

These seven decisions were approved by the user on 2026-12-19 UTC and apply to every later phase and final report.

| ID | Decision area | Frozen resolution |
|---|---|---|
| D1 | **Source hierarchy** | Polymarket **Gamma API** is authoritative for the per-market `feeSchedule` and the exact round close timestamp (`endDate`). **Explicitly banned** from close-time and fee calculations: the CLOB legacy base-fee fields (`maker_base_fee == 1000` / `taker_base_fee == 1000`, units undocumented) and CLOB `end_date_iso` (observed at midnight UTC rather than the 5-minute close). Both raw payloads must still be preserved and any disagreement logged. A per-market `feeSchedule`/`endDate` that cannot be validated against the slug window or rule metadata is unverified and blocks dependent calculations; the hardcoded `0.05` example may appear only as a documented example, never as a global runtime fee. |
| D2 | **Raw CLOB policy** | Re-download the raw `BTC_clob.jsonl.gz` archives for the non-holdout training dates **2026-09-15, 2026-09-16, 2026-09-17, 2026-09-18, 2026-09-19, and 2026-11-28** so labels and book depth are verified from the raw source. Store them under new v2 raw-archive paths with size, manifest line-count, checksum/fingerprint, and retrieval provenance. Never overwrite, delete, or rewrite existing v2.2 raw/parsed data or reports. |
| D3 | **Holdout seal** | `2026-11-01` through `2026-11-27` remains **strictly sealed until final evaluation**. Phase 1 uses only non-holdout dates. The holdout guard must fail closed and no downloader, writer, coverage report, or analysis entry point may open a sealed date. |
| D4 | **Legacy markets** | Retain legacy markets in **training** with `provisional_start_ref = True`, using the 60-second Chainlink TWAP start rule and **equality resolves Up (`W_T >= K`)**. Report stratified metrics for this legacy/provisional stratum alongside the verified-market stratum. The primary final-test claim uses verified markets; the legacy stratum is reported separately and never silently pooled into the verified headline result. |
| D5 | **Engine B oracle scope** | Under public-only constraints, Engine B uses a **60-second rolling TWAP proxy synthesized from public Binance + Coinbase spot streams**, plus a **strict spot-vs-TWAP strike-agreement filter**. The proxy is a model input only and never a settlement source. Archived Chainlink BTC/USD observations remain the settlement reference; if real-time settlement data are unavailable, emit `DATA_INVALID` and do not substitute Binance/Coinbase for Chainlink. The proxy and filter must be deterministic, timestamp-causal (availability by `received_timestamp`), and logged with the strike agreement result. |
| D6 | **Sizing and risk policy** | Produce two separate outputs: (a) a **1-share unit-edge research table** (primary research mode), and (b) a **$50 bankroll executable-size risk report** enforcing the venue **5-share minimum order size** and **0.01 tick size** (as fetched per market, not globally hardcoded). Orders that cannot satisfy minimum size/tick and configured risk limits are logged as **non-executable**; never silently reduce the exchange minimum or treat paper fills as live-realizable. The legacy 1% of capital per-order cap ($0.50 at $50) stays a hard gate for the executable-size report, so most current minimum orders are expected to be non-executable. |
| D7 | **B1 model formula** | Replace the legacy `analysis/twap_model.py` B1 variance and z-score conventions with the v2.0 specification formula. Legacy `analysis/twap_model.py`, its tests, and reports remain untouched historical artifacts and are not authoritative for v2.0. B1 must be verified against Monte Carlo before any use as a signal. |

## 2. Hypotheses and mechanisms (per engine)

### Engine A — TWAP-aware event-driven selective execution

**Mechanism claimed:** settlement is against a Chainlink 60-second TWAP, so at any time inside the window part of the settlement average is already observed. A settlement-aware probability estimate combined with momentum, mean reversion, order-book imbalance, and trade flow can identify moments across the window when a resting maker quote (or, as a separate cost benchmark, a taker order) has positive execution-adjusted expected value after fees, latency, adverse selection, and spread.

**Null/benchmarks:** the Polymarket midpoint/executable quote is a serious competitor; beating a coin flip is not evidence. Engine A must beat the market benchmark on out-of-sample probability quality and achieve positive net EV after realistic costs. Maker execution is the primary mode; taker results are reported separately as a cost benchmark.

**Complexity ladder:** A0 (market midpoint) → A1 (TWAP-aware probit baseline) → A2 (+ logistic momentum) → A3 (+ mean-reversion component) → A4 (hybrid logistic meta-model). A step is adopted only when it improves out-of-sample log loss and calibration over the previous step on validation data with confidence intervals; otherwise it is discarded and documented.

### Engine B — late-window fair-value sniper

**Mechanism claimed:** near settlement, a digital-option fair value can be estimated tightly enough that some quotes are mispriced by more than fees, slippage, and adverse selection. B0 spot-digital is a benchmark only; B1 TWAP-aware pricer is the primary model, verified against Monte Carlo and calibrated in the tails before any order could be simulated.

**Oracle scope (D5):** the model's spot/TWAP proxy is synthesized from public Binance + Coinbase spot streams using 60-second rolling windows. Entry is blocked unless the strict spot-vs-TWAP strike-agreement filter passes. Settlement labels come from archived Chainlink observations only; the proxy is never reported as a Chainlink observation or used to fabricate settlement labels.

## 3. Frozen thresholds and allowed search ranges

All tunables live in validated config files. Per-market values (fee rate/exponent, tick size, minimum order size, close time) are fetched at runtime and override examples; a missing or unverifiable value blocks dependent decisions. Thresholds are frozen at the base value for the final test; validation may select only within the listed ranges, and every evaluated configuration is logged in the experiment registry.

| Parameter | Frozen base | Allowed validation search range | Unit / note |
|---|---:|---|---|
| Minimum execution-adjusted net edge (both engines) | 0.02 | {0.01, 0.02, 0.03} | USDC per share, after fees, slippage, and adverse-selection estimate |
| Engine B time window | 10–60 seconds remaining | minimum remaining ∈ [10, 30] s; never inside the final 5 seconds | seconds before close; configurable lower bound |
| Engine B minimum tail-adjusted `\|z\|` | 1.5 | {1.0, 1.5, 2.0} | dimensionless |
| Tail calibration gate | 95% Wilson lower bound > breakeven price + fees | confidence ∈ {0.90, 0.95} | per predicted-probability / z / time bucket; minimum 100 observations per bucket |
| Tail-handling options | Gaussian B1 (baseline) | volatility multiplier ∈ {1.0, 1.25, 1.5} or Student-t df ∈ {4, 6, 10}; empirical Platt/isotonic fit on validation only | chosen by validation calibration quality, never PnL |
| Volatility lookbacks | 1s and 60s log returns | lookback windows {1s, 60s}; chosen on validation calibration | per-second log return unit; EWMA optional variant tested separately |
| Latency scenarios | conservative primary = 500 ms; stress = 1000 ms | {50, 100, 250, 500, 1000} ms | feed/order-arrival scenario, not a measured value |
| Fill model | conservative (queue-ahead + latency + cancellation uncertainty) | optimistic/base reported only as diagnostic | a single price touch is never a fill; queue position marked `uncertain` |
| Maker rebate | 0 | excluded from base case; optional labeled scenario only | never used to qualify a strategy |
| Virtual bankroll | $50 | fixed for executable-size report | USD |
| Per-order executable-size cap | 1% of bankroll = $0.50 | fixed per legacy risk policy (D6) | USD; minimum order cost above cap is non-executable |
| Max concurrent exposure | 4% = $2.00 | fixed for executable-size report | USD |
| Max daily loss | 2% = $1.00 | fixed for executable-size report | USD |
| Max weekly drawdown | 5% = $2.50 | fixed for executable-size report | USD |
| Venue minimum / tick | 5 shares / 0.01 (current BTC 5m sample) | fetched per market; never hardcoded as universal | shares / probability tick |
| Clock-offset warning threshold | 250 ms | configurable, report actual measured offset | local clock vs NTP; record startup and periodically |

**Settlement and metadata rules:** `settlement_model = twap60_final_window`; `W_T = average of Chainlink reference observations over the final 60 seconds before close`; `K = 60-second Chainlink TWAP at window start`; `Y = 1` iff `W_T >= K` (equality Up). Missing observations are never interpolated; if exact reference observations are unavailable the window is `settlement_data_incomplete` and excluded from headline results with its count reported. Gamma `endDate` must validate as `slug_epoch + 300s`; CLOB `end_date_iso` is not used for close deadlines. Gamma `feeSchedule.rate`/`exponent` determine fees using the verified docs formula `fee = C × feeRate × p × (1 - p)` (for exponent 1), subject to per-market rounding. Maker fee is per the market schedule; rebates are zero in the base case.

**B1 formula (D7).** Let `tau = T - t`, `A` be the time integral of observed settlement-reference values inside the closing window already observed over `[T-60, t]`, `S_t` the current reference spot, and `sigma_s` the per-second volatility scale so that per-second price standard deviation is `sigma_s * S_t`. Under the spec's zero-drift arithmetic-Brownian approximation:

- For `0 <= tau <= 60`: `mean = (A + S_t * tau) / 60`, `variance = sigma_s^2 * S_t^2 * tau^3 / 10800`, `p = Phi((mean - K) / sqrt(variance))`.
- For `tau > 60` (whole window still in the future): `mean = S_t`, `variance = sigma_s^2 * S_t^2 * (tau - 40)`, `p = Phi((mean - K) / sqrt(variance))`. The pre-window case must be verified by Monte Carlo alongside the in-window cases.

Legacy `analysis/twap_model.py` (discrete sampling variance, log-ratio z) is not used.

## 4. Primary and secondary metrics

- **Primary metric:** net expected value per fill under the conservative fill model (report alongside net EV per share, per filled share, per market, and with 95% day-block-bootstrap confidence intervals). The 1-share unit-edge research table is the primary research output.
- **Primary executable-size risk output (D6):** a separate $50 bankroll report enforcing fetched minimum order size, tick size, and risk caps; non-executable orders are explicitly reported and are not used to claim live feasibility.
- **Secondary metrics:** gross/net PnL; fill rate; fill-conditioned EV; Brier score and log loss versus Polymarket midpoint and executable quotes with paired confidence intervals; expected calibration error and reliability curves by probability bucket, z bucket, and time bucket; adverse-selection markouts at +1s, +5s, +30s, and settlement; maximum drawdown; win rate; average win and average loss; one-sided vs paired fills; effective sample size; number of tradable opportunities; calibration and execution robustness by day/volatility/spread/phase/latency/queue scenario; share of infeasible minimum orders.
- **Verdicts:** exactly one of `POSITIVE_EDGE_SUPPORTED`, `NEGATIVE_EDGE`, `INSUFFICIENT_EVIDENCE`, `FRAGILE` per engine.

## 5. Minimum evidence required to claim an edge

1. **Data integrity:** at least 5 complete non-holdout training days with a verified raw archive and per-market metadata; at least 95% coverage of the relevant settlement windows, with missing/incomplete windows counted and excluded rather than interpolated. Final test uses the sealed 27-day holdout in one frozen run.
2. **No-leakage and replay gates:** no-look-ahead tests pass; B1 closed-form vs Monte Carlo tests pass across the required tau grid and near-zero `ln(m/K)` cases within 3 Monte Carlo standard errors; all Phase 2+ settlement, fee, token-mapping, and book-integrity tests pass.
3. **Economic gate:** 95% day-block-bootstrap lower confidence bound of net EV per fill (conservative fill model, 500 ms base scenario, maker rebate 0) is strictly greater than zero on the final test, with the unit-share table reported first. Results must not depend on optimistic fills or faster-than-base latency; if they do, the verdict is `FRAGILE`.
4. **Calibration gate:** relevant tail buckets have at least 100 observations and the 95% Wilson lower bound of empirical win rate exceeds breakeven price plus fees; Brier/log loss beats the market benchmark on validation/final test with paired 95% confidence interval support.
5. **Sample gate:** at least 400 effective fills (and enough independent market windows/days for day-block bootstrap; minimum 10 distinct final-test days contributing eligible observations). If the minimum evidence is not reached, the verdict is `INSUFFICIENT_EVIDENCE`, never a soft positive.

## 6. Kill criteria (stop or reclassify)

An engine is declared `NEGATIVE_EDGE`, `FRAGILE`, or `INSUFFICIENT_EVIDENCE` and development stops or is redesigned if any of the following occurs:

- The holdout seal is breached, a required source cannot be verified, or data gaps/settlement uncertainty make results unreliable; no headline result is emitted for affected windows.
- B1 fails the Monte Carlo verification tolerance; or the implemented model cannot beat the market midpoint benchmark (Brier/log loss) out of sample with confidence-interval support.
- Validation shows no positive execution-adjusted edge under conservative fills at the 500 ms scenario with zero rebate; or the edge exists only with an assumed rebate, optimistic fills, or faster latency scenarios.
- The final-test 95% day-block-bootstrap lower confidence bound for net EV per fill is zero or negative.
- Fill-conditioned EV is negative, or adverse-selection markouts show the fill effect is the cause of apparent profits.
- Fewer than 400 effective fills or insufficient independent days/settlement coverage (then `INSUFFICIENT_EVIDENCE`, not a positive claim).
- At $50 executable size, all minimum orders are non-executable (still valid unit-share research; no live-capital claim may be made).

A negative or inconclusive result is a successful outcome and is reported as such.

## 7. Configuration-count discipline (multiple comparisons)

The experiment registry logs **every** configuration and threshold evaluated, including failures and rejected gates, per engine. Planned search budgets before the final test:

- **Engine B:** at most **12** validation configurations (model/tail-handling variants × allowed minimum-edge values; clock/window/|z| combinations are counted as configurations whenever changed).
- **Engine A:** at most **12** validation configurations across the A0–A4 ladder (one frozen configuration per selected ladder step plus no more than six tuning/gate variants; every extra run counts).

The final test is touched once per frozen configuration per engine, only after validation selects the final config and this pre-registration is frozen for the final run. Any configuration evaluated beyond these counts requires a dated pre-registration amendment **before** holdout access and is disclosed in every report header and final verdict. Never tune on the final test, never select thresholds on PnL alone, and report the total count alongside every confidence interval.

## 8. Analysis and reporting rules

- Chronological split: train/validation on non-holdout dates only; purge overlapping outcome windows and embargo at least the settlement window across boundaries; final test is the sealed `2026-11-01..27` holdout, opened only at final evaluation.
- Use day/session-block bootstrap confidence intervals; do not treat seconds or windows as independent.
- Report conservative-fill results first; label optimistic/base diagnostics as diagnostic only.
- Every decision (including `NO_TRADE`, `DATA_INVALID`, `RISK_BLOCKED`) is logged with machine-readable rejection reasons.
- All reports print unverified assumptions, current fee params/rules, and the configuration denominator.

## 9. Amendments

- **2026-12-19 UTC — v1.0:** Initial pre-registration recording the seven approved Phase 0 decisions (D1–D7) and frozen thresholds/ranges/search budgets. No final-test data had been read; holdout `2026-11-01..27` remained sealed.
