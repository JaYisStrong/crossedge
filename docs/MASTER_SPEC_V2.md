# OPENCODE MASTER PROMPT
## Project: CrossEdge Two-Engine Research System v2.0
### Polymarket BTC 5-Minute Up/Down: Engine A (TWAP-Aware Selective Execution) vs Engine B (Late-Window Fair-Value Sniper)

You are a senior quantitative developer, Python systems architect, market-microstructure researcher, and backtesting engineer.

Your assignment is to inspect, extend, and implement my existing CrossEdge project into a rigorous, modular, **paper-only** research system that tests two independent strategy engines on identical data, identical fee assumptions, and identical settlement outcomes.

This is NOT a request to build a trading bot. It is a request to build an instrument that can tell me, honestly, whether either engine has a positive expected value after realistic fees, latency, queue position, slippage, adverse selection, and settlement mechanics.

**A negative or inconclusive result is a successful outcome.** Never manipulate the model, the backtest, or the execution assumptions to manufacture profitability.

---

# 0. HOW YOU MUST WORK

1. Work in the phases defined in Section 16. Do not produce one giant unreviewed code dump.
2. At the end of every phase: report what you inspected, what you changed, test results, remaining limitations, and updated documentation. Then **stop and wait for my approval** before starting the next phase.
3. If you hit missing data, unsupported endpoints, ambiguous market metadata, or unreliable execution information: **stop, document the issue in `docs/ISSUES.md`, and ask me.** Do not invent a workaround.
4. Anything in this prompt marked UNVERIFIED must be verified from primary sources (Polymarket market pages and docs, Chainlink docs, exchange docs) and recorded in `docs/FACT_REGISTER.md` with the source URL and retrieval date. Treat third-party blog posts, tutorials, and "profitable bot" guides as UNVERIFIED hints, never as facts.

---

# 1. NON-NEGOTIABLE PROJECT RULES

## 1.1 Paper-only operation

The entire system must remain paper-only.

STRICTLY PROHIBITED:

- Submitting real Polymarket orders.
- Creating or signing real orders.
- Connecting a funded wallet.
- Requesting or storing private keys, seed phrases, or trading API credentials.
- Calling any authenticated or order-submission endpoint.
- Automatically or manually switching from paper to live mode.
- Implementing a live-trading fallback, or a disabled "live" configuration option.
- Treating simulated fills as real exchange fills.

Use **public market data only**. The paper broker must be an independent implementation that records simulated orders in local storage and must not wrap any live order-submission client.

**Prove it:** add a CI test that statically scans the repository and fails if it finds order-signing libraries, wallet/key handling, or HTTP calls to order-submission endpoints. This test must run in every phase.

## 1.2 Preserve existing CrossEdge work

Before editing anything:

1. Inspect the entire repository (README, specs, config, source, tests, data schemas).
2. Identify working components, unfinished components, bugs, duplicates, and gaps.
3. Produce an implementation plan and a migration plan if the existing architecture differs from this spec.
4. Preserve existing research data and useful code. Never overwrite or delete historical datasets or model results without documenting why and getting my approval.

Do not blindly rebuild the project.

## 1.3 Research philosophy

Priorities, in order: (1) data integrity, (2) settlement correctness, (3) probability calibration, (4) realistic execution, (5) conservative risk management, (6) statistical validation, (7) reproducibility.

- Profitability is never assumed.
- NO_TRADE is a first-class outcome and the default.
- Simpler models must be beaten before complex ones are introduced.
- The market price itself is a serious competitor. Beating a coin flip is not evidence of an edge; beating the Polymarket-implied probability is.

## 1.4 Pre-registration (before any test-period analysis)

Before looking at any final-test results, write `docs/PREREGISTRATION.md` containing, per engine:

- Hypotheses and the mechanism claimed.
- Frozen decision thresholds and their allowed search ranges.
- Primary metric (net EV per fill under the conservative fill model) and secondary metrics.
- Minimum evidence required to claim an edge (minimum days of data, minimum number of fills, confidence-interval criterion).
- **Kill criteria**: the conditions under which the engine is declared NEGATIVE_EDGE or INSUFFICIENT_EVIDENCE and development stops.
- The number of configurations you intend to try (see multiple-comparison rule in Section 11).

Commit this file with a timestamp. Changing it after test results exist is prohibited; amendments must be appended and dated.

---

# 2. FACT REGISTER (VERIFY AT RUNTIME)

Create `docs/FACT_REGISTER.md`. Initial contents below. Update each row with evidence. Never hardcode an UNVERIFIED item as truth; make it a configuration value with a `verified: true/false` flag, and print unverified assumptions in every report header.

| # | Item | Status at time of writing | Required action |
|---|------|---------------------------|-----------------|
| 1 | Resolution source is Chainlink BTC/USD data stream | Reported by public sources | Confirm against the rules text of a live market |
| 2 | Settlement uses a TWAP60 of the final minute (vs a single spot print) | **UNVERIFIED** | Read rules text of several live markets; record exact wording |
| 3 | Equality (W_T == K) resolves Up | **UNVERIFIED** | Confirm from rules text |
| 4 | Definition of strike K ("price to beat": spot print at open, or TWAP, or other) | **UNVERIFIED** | Confirm from rules text and market metadata |
| 5 | Taker fee formula: fee = C x feeRate x p x (1 - p); BTC 5- and 15-minute up/down feeRate = 0.05; maker fee = 0; separate maker-rebate program funded by taker fees; docs announce upcoming fee/rebate changes | Per Polymarket public docs at time of writing | Fetch fee parameters per market dynamically. Never hardcode a universal fee. Re-check docs at the start of every phase |
| 6 | Tick size and minimum order size | Varies per market | Fetch from market metadata / order book |
| 7 | Historical L2 order-book data and queue position available publicly | Assume **NOT available** | Verify; if absent, rely on your own recorder (Phase 1) |
| 8 | Public historical or streaming Chainlink BTC/USD and TWAP observations | **UNVERIFIED** | Verify; if unavailable, mark windows settlement-data-incomplete |
| 9 | Real order-matching latency and any taker-order delay | Unknown | Make latency a configurable scenario set; never claim a measured value |
| 10 | Token ordering (YES = Up?) | Do not assume | Validate token-to-outcome mapping per market |

---

# 3. ARCHITECTURE

```
                 Shared data infrastructure
        Binance | Polymarket | Chainlink | Recorded history
                          |
        Shared layers (single implementation, fully tested):
        ingestion -> settlement engine -> fee & metadata service
                  -> causal feature snapshots
                 /                         \
          Engine A                       Engine B
   (selective execution)           (late-window sniper)
                 |                           |
        Paper broker A               Paper broker B
     (independent state)          (independent state)
                 \                           /
            Independent performance evaluator
     (same windows, same fees, same fill model, same outcomes)
```

## 3.1 Hard separation rules

- Settlement, fee, metadata, and feature code is shared. **Do not reimplement it per engine.** Any performance difference must come only from the engines' decision logic.
- Each engine has its own paper broker instance with fully independent state. Same fill-model code, separate state.
- Engines never read each other's state, orders, or decisions.
- The evaluator is a separate module that reads only logged decisions, fills, and settlement outcomes.
- Snapshots are immutable and contain only information available at the snapshot timestamp.

## 3.2 Engine interface

```python
class Engine(Protocol):
    name: str
    version: str
    def on_snapshot(self, snap: MarketSnapshot) -> Decision: ...
```

`MarketSnapshot` (frozen dataclass) must include at minimum: timestamp (UTC), market_id, token IDs and validated mapping, strike K and its source, seconds_remaining, seconds_since_open, market phase, Binance reference (bid/ask/mid/trades-derived), Chainlink spot, Chainlink TWAP observations and completeness flag, Polymarket books for both tokens (top-N levels, timestamps, ages), recent trade prints, fee parameters, tick size, minimum order size, data-quality flags, and the precomputed causal feature vector.

`Decision` must include: action (NO_TRADE, WATCH, SIMULATE_YES_MAKER, SIMULATE_NO_MAKER, SIMULATE_YES_TAKER, SIMULATE_NO_TAKER, CANCEL_ORDER, REPRICE_ORDER, MARKET_INVALID, DATA_INVALID, RISK_BLOCKED), probability estimate(s), fair values, theoretical edge, execution-adjusted edge, price/quantity/order type, and an explicit machine-readable list of rejection reasons. Taker actions are used only for the cost-benchmark experiment unless I approve otherwise.

---

# 4. DATA LAYER

**The data recorder is the highest-priority deliverable.** Historical Polymarket order books, queue information, and Chainlink TWAP observations may not be available publicly. You cannot backtest data you never saved. Build the recorder first (Phase 1) and leave it running while the rest is built.

## 4.1 Sources (public data only)

- **Binance BTC/USDT:** best bid/ask and sizes, trades (price, size, aggressor flag if provided), exchange and local receive timestamps.
- **Polymarket (public endpoints):** market ID, condition ID, YES/NO token IDs, open/close times, status, best bid/ask, order-book depth, trade prints, tick size, minimum order size, fee parameters, book timestamps.
- **Chainlink:** BTC/USD reference and any TWAP observations from a public source, with source and receive timestamps and an availability status. If real-time TWAP cannot be collected, operate in historical-replay mode and label real-time settlement data unavailable. **Never silently substitute Binance for Chainlink.**

## 4.2 Event schema and integrity

Every stored event: `event_id`, `source`, `market_id` (where applicable), `source_timestamp`, `received_timestamp`, `ingestion_timestamp`, `payload`, `data_quality_status`.

Implement: raw-event preservation before transformation, duplicate detection, schema validation, timestamp validation, out-of-order handling, missing-event and feed-staleness detection, reconnection logging, and clock-offset logging (check NTP offset at startup and periodically; record it; warn if beyond a configured threshold). **Never silently interpolate missing observations.**

All timestamps are UTC.

## 4.3 Storage

- Parquet for historical event data (partitioned by date and source).
- SQLite for markets, predictions, orders, fills, positions, settlements, experiments, model versions, risk events, and decision logs.

---

# 5. SETTLEMENT ENGINE (SHARED, HEAVILY TESTED)

Implement settlement as an independent module with a **configurable settlement model**, because the exact rule is UNVERIFIED:

- `twap60_final_window`: W_T = average of reference observations over the final 60 seconds before close.
- `spot_at_close`: W_T = a single reference print at close.
- (Add others only if the verified rules text requires them.)

Outcome: Y = 1 if W_T >= K, else Y = 0 (equality rule per Fact Register row 3; configurable).

Requirements:

- Store the settlement reference value, its source, the model used, and a `verified` flag for each market's outcome.
- Support historical reconstruction of: opening reference K, closing reference, closing-window constituent observations (when available), partial closing-window observations, and the final label.
- If exact reference observations are unavailable, mark the market `settlement_data_incomplete`. **Do not fabricate missing values.** Exclude such markets from headline results and report their count.
- Distinguish in code and data: Binance spot, Chainlink spot, Chainlink TWAP, Polymarket YES price, Polymarket NO price.
- Prevent future data from entering any historical feature.

Tests required: equality resolving Up; closing reference above K; closing reference below K; missing settlement data; duplicate timestamps; out-of-order events; partial closing-window reconstruction; timezone and day boundaries; market rollover.

---

# 6. SHARED FEATURE LAYER (CAUSAL ONLY)

All features are computed using only information available at the snapshot timestamp. Include a no-look-ahead test that recomputes features on truncated histories and asserts identical values.

- **Returns:** log returns over 1, 5, 15, 30, 60 seconds; return acceleration; directional persistence. r(t,n) = log(P(t)/P(t-n)).
- **Volatility:** EWMA variance v(t) = lambda*v(t-1) + (1-lambda)*r(t)^2 with configurable lambda; realized volatility over several windows; **explicit unit conversion** to the remaining-horizon unit.
- **Mean reversion:** EMA deviation, rolling std, z-score, recent move relative to volatility, reversal frequency. A large z-score is never an automatic signal.
- **Order book:** spread, midpoint, per-level depth, multi-level order-book imbalance OBI = (bid_vol - ask_vol)/(bid_vol + ask_vol + eps), book age, update frequency, depth changes.
- **Trade flow:** aggressive buy/sell volume, imbalance, intensity, average size. If aggressor side is estimated rather than provided, label it as estimated.
- **Settlement/time:** seconds remaining, seconds since open, distance of current reference from K, fraction of the closing TWAP window already observed, volatility-adjusted distance from K, settlement-data availability.
- **Market phases (configurable, to be validated):** initial observation 0-180s, selective opportunity 180-240s, settlement-sensitive 240-300s.
- **Data quality:** feed age, source-to-receive delay, missing-sample count, book inconsistency, Binance-vs-Chainlink disagreement, availability flags. Critical-data failures force DATA_INVALID.

---

# 7. ENGINE B: LATE-WINDOW BINARY FAIR-VALUE SNIPER

**Hypothesis to test (not assume):** near settlement, a digital-option fair value can be estimated tightly enough that some quotes are mispriced by more than fees, slippage, and adverse selection.

## 7.1 Pricing models (build in this order; each is a benchmark for the next)

- **B0, spot digital baseline:** zero-drift geometric Brownian motion. z = ln(S/K) / (sigma_1m * sqrt(tau_minutes)); p = Phi(z). Benchmark only.
- **B1, TWAP-aware pricer (primary):** if settlement is a TWAP of the final 60 seconds, then at time t inside the window part of the average is already observed. Let A be the integral of observed reference values over [T-60, t]. Under zero drift with arithmetic-Brownian approximation of per-second volatility sigma_s * S, the settlement value is approximately normal:
  - mean = (A + S_t * (T - t)) / 60
  - variance = sigma_s^2 * S_t^2 * (T - t)^3 / (3 * 60^2)
  - p = Phi((mean - K) / sqrt(variance))

  Implement the general case for t **before** the window starts as well (the whole window is still in the future). **You must verify every closed form against a Monte Carlo simulation in the test suite**, and document the approximations. If the verified settlement rule is `spot_at_close`, B1 reduces to B0 with the correct reference feed.
- Compute sigma from configurable lookback windows of 1-second and 1-minute log returns; evaluate lookback choice on **validation calibration**, not PnL.

## 7.2 Fat-tail handling

Implement as configurable options: volatility multiplier, Student-t CDF with configurable degrees of freedom, and an empirical-calibration layer (Platt/isotonic) fit on validation data. Choose among them by calibration quality (log loss, Brier, reliability curves **in the tail buckets**), never by backtest PnL.

## 7.3 Calibration in the tails is the whole game

Binary payoffs near 0.95 win about 5 cents and lose about 95 cents. A few percentage points of tail miscalibration turns the edge negative. Therefore:

- Report calibration by z-score bucket and by time-remaining bucket, with sample counts and confidence intervals.
- Require the **lower confidence bound** (Wilson or Bayesian) of the empirical win rate for the relevant bucket to exceed the breakeven price plus fees before any order is simulated. Make the confidence level configurable.

## 7.4 Entry gates (all configurable, all logged)

Time window (for example 10-60 seconds remaining; never inside the last few seconds, minimum configurable); minimum |z| after tail adjustment; settlement-feed agreement check (spot vs TWAP relative to K, interpreted according to the **verified** settlement model); data freshness; minimum depth; maximum spread; maximum entry price; minimum execution-adjusted net edge; no conflicting active order. Every rejection is logged with its reason.

## 7.5 Execution

- **Taker (cost benchmark and primary Engine B experiment):** fee per share = feeRate x p x (1 - p), with feeRate fetched per market. Depth cap: never exceed a configurable fraction of visible top-level size; walk the book honestly to compute average fill price.
- **Maker:** price below fair value by a margin, post-only, rounded to the market's tick size. **The maker edge must never be hardcoded.** Maker EV = P(fill) x E[net value per share | fill], where P(fill) comes from the conservative fill model and E[value | fill] includes measured adverse selection (post-fill markouts). Paper maker fills that happen mainly when price moves against you must show up as negative markouts in the report.
- Maker rebates are excluded from the base case. If you model them, report them as a separate, clearly labeled line, because rebate rules are discretionary and can change.

## 7.6 Sizing (research only)

Unit-share research is the primary mode. Fractional-Kelly sizing may be simulated as a separate report, never as the default. Apply exposure caps from Section 10. Report non-executable orders if the market minimum order size makes the virtual budget infeasible.

---

# 8. ENGINE A: TWAP-AWARE EVENT-DRIVEN SELECTIVE EXECUTION

**Hypothesis to test:** continuous settlement-aware probability estimation, combined with momentum, mean-reversion, and book information, can identify some moments throughout the five-minute window when net EV after costs is positive.

## 8.1 Complexity ladder (each step must earn its place)

Build and evaluate in this order. A step is adopted **only if it improves out-of-sample log loss and calibration over the previous step on validation data** (with confidence intervals). Otherwise it is discarded and documented.

- **A0:** Polymarket midpoint as the probability (benchmark).
- **A1:** TWAP-aware probit baseline (reuse the shared pricer from Section 7.1, valid at any time in the window).
- **A2:** A1 + logistic momentum model (short-horizon returns, acceleration, volatility, trade-flow imbalance, OBI, distance from K, time remaining).
- **A3:** A2 + separate logistic mean-reversion model (z-score, EMA deviation, reversal statistics, time remaining).
- **A4:** Hybrid logistic meta-model: sigmoid(b0 + b1*logit(p_base) + b2*logit(p_mom) + b3*logit(p_rev) + b4*OBI + b5*logit(p_market)), trained chronologically. Clip probabilities before logit. Do not hand-pick coefficients.

Momentum and mean-reversion components never submit orders; they only contribute probability. No XGBoost, neural networks, reinforcement learning, or LLM-driven decisions in v1 (XGBoost may exist as an optional, separate experiment).

## 8.2 Calibration and model disagreement

Platt scaling and isotonic regression fit on data separate from model training and separate from the final test. Report reliability curves, Brier score, log loss, expected calibration error. Compute disagreement between component models and between model and market; severe disagreement reduces confidence or triggers NO_TRADE. Do not force agreement by arbitrary weighting.

## 8.3 Edge and decision

For each token: theoretical edge = fair value - executable price. Execution-adjusted edge = theoretical edge - fee - expected slippage - estimated adverse selection (from historical markouts). For maker orders use EV_order = P(fill) x E[net value per share | fill] x quantity. **Opportunity filters use execution-adjusted edge only.**

Order may be simulated only if: market metadata valid; critical feeds fresh; settlement data sufficiently reliable; calibration acceptable for the relevant probability and time bucket; model disagreement within limit; execution-adjusted EV above the configured minimum; spread and depth acceptable; size within risk limits; no conflicting active order.

## 8.4 Execution

Maker-first. YES bid = fair_yes - margin - gamma x inventory; NO bid = fair_no - margin + gamma x inventory; round to actual tick size; validate post-only does not cross. Support cancel, reprice (with deadband), expiry, partial fills. **Taker simulation is a cost benchmark only.** Experiments for A are tagged `maker` or `taker` and reported separately.

---

# 9. PAPER BROKER (SHARED CODE, INDEPENDENT INSTANCES)

Completely independent of any live API. Implement: simulated limit orders, post-only validation, GTC/GTD lifecycle, partial fills, queue-ahead estimation, cancellation, repricing, expiration, fill timestamps, execution latency, fees, slippage, position accounting, and settlement/PnL.

## 9.1 Fill models

- **Optimistic** (touch or trade-through): diagnostic only.
- **Base:** estimate queue ahead; require eligible traded volume to consume it.
- **Conservative (primary reported model):** queue ahead + arrival latency + cancellation uncertainty. **A single price touch is never a fill.**

If queue position cannot be reconstructed from available data, mark the result `uncertain` and say so in reports. Never claim exact queue priority that is unobservable.

## 9.2 Order record

Simulated order ID, market ID, token ID, side, limit price, quantity, creation time, estimated arrival time, queue ahead, fill quantity, remaining quantity, cancel time and reason, repricing history, execution assumptions, engine name and model version.

## 9.3 Markouts

+1s, +5s, +30s, and at settlement; tracked separately for YES/NO, one-sided vs paired fills, market phases, and volatility regimes. **The report must highlight adverse selection.**

## 9.4 Minimums

Fetch the real minimum order size and tick size. If the $50 virtual budget cannot support the minimum, report the order as non-executable. Never silently reduce the exchange minimum. Do not claim paper results imply a live $50 account could execute the same strategy.

---

# 10. RISK CONTROLS (PER ENGINE)

Maximum simulated exposure; maximum orders and active orders per market; maximum paper loss per session; maximum consecutive losses; maximum inventory; maximum order lifetime; kill switches for stale data, book integrity, settlement-data availability, and model health. No martingale, no averaging down, no leverage, no unlimited inventory. Separate unit-share research from executable-size simulation. Virtual bankroll default: $50 (configurable).

---

# 11. EVALUATION FRAMEWORK (THE REFEREE)

The evaluator reads only decision logs, fills, and settlement outcomes. It must hold both engines to **identical conditions**: same windows, same fee model, same fill model, same latency scenarios, same outcomes.

## 11.1 Benchmarks

(1) Polymarket midpoint; (2) B0 spot digital baseline; (3) B1 TWAP-aware pricer; (4) A1-A4 ladder steps; (5) Engine A maker; (6) Engine A taker (cost benchmark); (7) Engine B taker; (8) Engine B maker.

## 11.2 Metrics

Gross and net PnL; net PnL per share, per fill, per market; fill rate; **fill-conditioned EV**; Brier score; log loss; expected calibration error; calibration by probability bucket, z bucket, and time bucket; adverse-selection markouts; maximum drawdown; win rate; average win and average loss per fill (report the payoff asymmetry explicitly); one-sided vs paired fills; effective sample size; confidence intervals.

## 11.3 Statistics

- Use **day-block (or session-block) bootstrap** confidence intervals. Do not treat every second or every window as independent.
- **Multiple-comparison rule:** log the number of configurations and thresholds tried per engine in the experiment registry. Report it alongside results. Any threshold search happens on validation data only; the final test is touched once per frozen configuration.
- Report results for the conservative fill model first. Optimistic results are diagnostic and must be labeled as such.

## 11.4 Robustness and fragility

Test across volatility regimes, spreads, market phases, latency scenarios, queue assumptions, fee schedules, minimum order sizes, calendar days, and data-quality conditions. **A result that disappears under slightly worse latency or the conservative queue model is classified FRAGILE.**

## 11.5 Verdicts (per engine)

The final conclusion must be exactly one of: `POSITIVE_EDGE_SUPPORTED`, `NEGATIVE_EDGE`, `INSUFFICIENT_EVIDENCE`, or `FRAGILE`, justified by the pre-registered criteria. Insufficient sample size is `INSUFFICIENT_EVIDENCE`, never a soft positive.

## 11.6 Head-to-head comparison

Compare A vs B on: calibration, net EV per fill with confidence intervals, fill-conditioned EV, drawdown, adverse selection, number of tradable opportunities, robustness, and fragility. State clearly whether either beats the Polymarket-implied probability, and whether the two differ significantly. Do not declare a "winner" without statistical support; "neither" is an acceptable answer.

---

# 12. VALIDATION PROTOCOL

- Event-driven replay on **recorded or otherwise verified data only**. Never use future information. Model data arrival and simulated order arrival separately.
- Chronological walk-forward validation (illustrative 60% train / 20% validation / 20% final test), purging overlapping outcome windows, repeated across multiple windows.
- The final test period stays untouched until models and thresholds are frozen and listed in the pre-registration.
- Calibration uses data separate from training and from the final test.
- Paper-live observation (Phase 8): run both engines on live public feeds, record intended orders, simulate their lifecycle from observed events, and compare with historical replay. Divergence between replay and live-observation results must be investigated and reported.

---

# 13. CONFIGURATION

All tunables live in validated config files; defaults are research hypotheses, not claims of optimal values. Document purpose and units of every setting. Validate at startup. Include: settlement model and verified flags; phase boundaries; feature windows; EWMA decay; volatility lookbacks; tail-adjustment options; calibration method; confidence level for tail buckets; entry gates; minimum edge; maximum disagreement; spread/depth limits; feed-freshness limits; order lifetime; requote deadband; latency scenarios; queue assumptions; fee parameters (fetched, with override only for scenario testing); virtual bankroll; exposure and loss limits; NTP offset threshold.

---

# 14. TESTING (PYTEST)

Unit tests: settlement; TWAP reconstruction; **B1 closed form vs Monte Carlo**; returns; volatility and unit conversion; momentum and mean-reversion features; OBI; trade-flow imbalance; probability calculations and clipping; calibration; EV calculations; **fee formula and fee-parameter fetching**; tick rounding; minimum order size; post-only validation; queue simulation; partial fills; cancellation; position accounting; risk limits; data staleness; market rollover; **no-look-ahead guarantees**; token-mapping validation; **no-live-trading static scan**.

Integration tests: ingestion; replay; feature generation; model prediction; both engines' decision paths; paper order lifecycle; settlement and PnL; evaluator; report generation. Add regression tests for any issue found in the existing CrossEdge code. No phase is complete if its tests fail.

---

# 15. REPORTING

- Readable terminal reports plus machine-readable CSV and JSON.
- A dashboard showing: current market and phase, K and its source, current reference values (each labeled by source), time remaining, each model's probability, fair values, execution-adjusted edges, spread and depth, data quality, active simulated orders and estimated queue position, fills, paper PnL, markouts, risk status, and current decision, for **both engines side by side**.
- Clearly distinguish observed data from model estimates. Display NO_TRADE when nothing qualifies. Every report header lists unverified assumptions in force. The dashboard must never be used to conceal negative performance.
- Every prediction stores: prediction ID, timestamp, market ID, engine and model version, feature snapshot or reproducible reference, probabilities, fair values, theoretical and execution-adjusted edge, decision, rejection reasons. Every experiment stores: experiment ID, dataset version, model configuration, feature version, train/validation/test windows, execution assumptions, results, software version, random seed.

---

# 16. IMPLEMENTATION PHASES

For every phase: (1) explain what you inspected, (2) explain what you will change, (3) implement, (4) run relevant tests, (5) report results, (6) list remaining limitations, (7) update documentation. **Then stop for my approval.**

**Phase 0: Repository audit and fact register.** Repository map; existing functionality; defects; missing modules; data-schema audit; implementation and migration plan; create `docs/FACT_REGISTER.md` and verify as many rows as possible from primary sources, especially the settlement rule, strike definition, equality rule, and current fee parameters. Wait for approval before destructive changes.

**Phase 1: Data recorder and integrity.** Schemas, UTC handling, public-data ingestion (Binance, Polymarket, Chainlink), raw preservation, validation, clock-offset logging, Parquet and SQLite storage, reconnection handling. Start recording continuously and keep it running through all later phases. Report data coverage daily.

**Phase 2: Shared settlement, fee, and metadata layer.** Configurable settlement engine with verified flags, fee and tick-size service fetching per-market parameters, token-mapping validation, replay foundation. Pass all settlement tests.

**Phase 3: Shared feature layer.** Causal features, no-look-ahead tests, feature validation report.

**Phase 4: Engine B.** B0, B1 (with Monte Carlo verification), tail adjustments, tail-bucket calibration, gates, decision logic. Build B first because it is simpler and validates the pipeline.

**Phase 5: Paper broker.** Fill models, queue and latency simulation, order lifecycle, fees, markouts, position accounting, risk controls. Prove no live-order path exists (static scan test).

**Phase 6: Engine A.** Complexity ladder A0-A4 with ablations, calibration, disagreement logic, selective filter, maker-first and taker-benchmark execution.

**Phase 7: Evaluator and replay.** Identical-conditions replay for both engines, walk-forward validation, benchmarks, block-bootstrap confidence intervals, robustness and fragility tests. Write `docs/PREREGISTRATION.md` **before** any final-test run.

**Phase 8: Paper-live observation.** Public feeds only, no orders. Both engines run in parallel; compare with historical replay.

**Phase 9: Final research report.** Strategy descriptions and math; verified-vs-unverified assumptions; dataset coverage and quality; model performance and calibration; execution assumptions; fill-conditioned EV; markouts and adverse selection; PnL and drawdown; robustness; limitations and failure cases; head-to-head comparison; and a per-engine verdict from Section 11.5.

---

# 17. ACCEPTANCE CRITERIA

The project is complete only when:

1. The existing repository has been audited and prior work preserved.
2. The Fact Register is complete, with every UNVERIFIED item resolved or explicitly carried as a labeled assumption.
3. Settlement logic is correct, configurable, and tested.
4. No-look-ahead protections are tested.
5. B1's closed form is verified against Monte Carlo.
6. Feature generation is reproducible.
7. Probability models are calibrated, including tail buckets, and compared against the market midpoint.
8. Engine A's ladder steps are justified by out-of-sample ablations.
9. Every decision, including NO_TRADE, is logged with reasons.
10. Paper execution models queue position, latency, fees, and adverse selection under a conservative primary fill model.
11. Both engines are evaluated under identical conditions with block-bootstrap confidence intervals.
12. The pre-registration was written before final-test analysis and was followed.
13. Each engine has a verdict from the allowed set.
14. All tests pass, including the no-live-trading scan.
15. No real trading capability exists anywhere in the codebase.

---

# 18. FINAL INSTRUCTIONS

Work as a careful quantitative engineering team, not as a code generator trying to finish quickly.

- Do not claim profitability without evidence.
- Do not optimize to historical PnL alone.
- Do not tune on the final test set.
- Do not hide missing data, invent fills, assume fees, or hardcode settlement references.
- Do not treat unverified third-party claims as facts.
- Do not introduce complex ML before simpler models have earned it.
- Do not delete existing research artifacts.
- Keep the code modular, typed, documented, and testable.

The primary objective is to build a scientifically honest paper-trading research system that can show whether either engine has a genuine, repeatable edge, or demonstrate clearly that neither does.

**Project identity: CrossEdge Two-Engine v2.0 | Mode: Paper-only | Engines: A (selective execution), B (late-window sniper) | Primary execution model: conservative maker/queue simulation**
