# CrossEdge v2.2: Final Research Specification

This is the consolidated plan for a paper-trading project that tests whether a maker strategy, using Binance BTC prices as a signal, earns positive expected value on Polymarket short-duration BTC Up/Down markets after fees, latency, and adverse selection. The most likely result is no durable edge, and a clean negative result counts as success because it costs nothing. As of November 28, 2026. General information, not financial advice.

## 1. Scope and expectations

- **Paper only.** No wallet, private key, funded account, or authenticated order in the research phase.
- **Not risk-free arbitrage.** The settlement price source can differ from Binance, and a price gap alone guarantees nothing.
- **Small dollar scale.** At $50 of capital, even a real edge earns cents per day. Treat this as a learning project, and treat any later real money as tuition.
- **Evaluate per share, not per dollar.** Edge per share does not depend on account size, so the research phase measures profit per share. Account size only matters for risk limits and for whether live trading is feasible (section 9).

## 2. Strategy: maker-first spot-to-probability

Estimate the fair probability of YES from Binance spot data, then post resting buy orders below fair value on both tokens. Buying NO at one minus fair value is how you quote the sell side of YES, because you cannot post a YES ask without holding YES shares. Cancel quickly when spot moves against a resting order.

**Why maker:** makers avoid taker fees, which Polymarket applies to its fast crypto markets, and the strategy needs less raw speed than sniping stale quotes. The main risk is adverse selection: resting orders fill disproportionately right after spot moves against you.

**Variants (kept few to limit data-mining):**

- **A. Maker quoting (primary).** Buy-side quotes only, YES bid and NO bid.
- **B. Taker snipe (control).** Cross the spread when edge exceeds fees and slippage. Run only to confirm it is unprofitable.

Cross-market consistency trading and machine learning are out of scope until A passes its gates.

## 3. Market specification (required per market)

Simulate a market only if every item is verified from that market's own rules. If any item cannot be verified, exclude the market.

- Market ID, YES token ID, NO token ID
- Settlement reference source (do not assume Binance; confirm the oracle named in the rules)
- Start reference price and how it is captured
- Settlement timestamp and comparison rule, including whether equality counts as Up
- Fee rule for that market, loaded from Polymarket's current fee documentation, never hardcoded
- Minimum order size and tick size, loaded from the API

**Reference basis:** record the Chainlink BTC/USD stream itself alongside Binance (note: Polymarket's real-time stream rejected unauthenticated subscriptions in testing, so live capture of the Chainlink price is not available under the public-only constraint; the public dataset includes it) and measure the Binance-to-Chainlink basis directly. Only if that stream is unavailable, fall back to a multi-source composite measured against settlement outcomes. That basis error is an input to model uncertainty.

## 4. Probability models

Work in seconds, using Binance mid-price ((bid + ask) / 2 from the book ticker) rather than last trades. Last-trade returns include bid-ask bounce, which inflates volatility.

```
r_i = ln(M_i / M_{i-1})       per-second log returns of the mid-price
s   = sample std of r_i over the window (n-1 divisor)
tau = seconds remaining to settlement
```

```latex
P(\text{YES}) = \Phi\left(\frac{\ln(S/K)}{s\sqrt{\tau}}\right)
```

S is current spot, K is the start reference price, and Phi is the standard normal CDF. Use time-aligned 1-second returns; If samples are missing, estimate variance per second as the sum of squared returns divided by total elapsed time (section 16.5), so s and tau stay in the same unit.

**Settlement variable (confirmed on training days):** BTC 5-minute markets resolve on the Chainlink BTC/USD 60-second TWAP stream. On 5 training days (September 15 to 19), using the 60-second TWAP at window start as the reference matched actual outcomes in 1,424 of 1,427 windows (99.79%), against 92.01% when the start was a spot print (section 7.2). So the settlement variable is an average, not a single spot print. Settlement is the 60-second Chainlink TWAP at window end compared with the 60-second TWAP at window start, and equality counts as Up. Re-confirm on 3 more training days before freezing. The plain normal model above is therefore only a baseline. The primary model is TWAP-aware, with S taken from the Chainlink feed itself because that is what settles. The full formulas, with separate cases for more than and fewer than 60 seconds remaining, and the Monte Carlo test grid are in section 16.1. Build this as its own module rather than patching the plain formula.

**Compare four models out of sample, in this order:**

1. Polymarket mid-price (the benchmark).
2. The normal model above.
3. The same model with the drift term, z = (ln(S/K) - 0.5 s^2 tau) / (s sqrt(tau)). It shifts z by about 0.001 over 5 minutes, so expect no difference.
4. An empirical-return model that estimates P(end >= start) from historical returns over comparable remaining-time windows.

Add EWMA volatility as a variant of each. Student-t and machine learning wait until a model beats the market benchmark. Skip trading in the last N seconds when S is near K, tuning N on training data only.

## 5. Quoting rules

**Fair value for quoting** is the market mid plus the model's validated out-of-sample contribution, not the raw model probability.

```
bid_yes = FV - margin - gamma*q          (round down to tick)
bid_no  = (1 - FV) - margin + gamma*q    (round down to tick)
margin >= expected adverse selection + expected fees + safety buffer
q = net YES inventory for the window, in [-1, 1]
```

- **Buy side only.** Selling YES you do not own requires minting YES+NO pairs, which locks extra collateral.
- **Post-only.** Reject or reprice any quote that would cross the current best bid or ask.
- **Post-rounding gate.** After rounding to tick size, require fair value minus quote to be at least 1.5 ticks (starting value). Skip quoting if rounding eats the margin.
- **Requote deadband.** Cancel and replace only if fair value moves more than half a tick. A replacement goes to the back of the queue, so reset queue-ahead to full depth at that price.
- **Inventory limits.** Cap YES, NO, and combined exposure per market and in total. Stop adding to a side at its cap.
- **Edge ceiling.** If the model differs from the market mid by more than 10 points, log an anomaly instead of quoting. Large gaps usually mean a stale feed, wrong K, or bad volatility.
- **Market filters.** Reject on wide spread, thin depth, stale quotes, a large Binance-to-Polymarket timestamp gap, or inconsistent book updates.
- **Paired fills.** Track windows where both bids fill with bid_yes + bid_no below 1.00 (locked profit at settlement) versus one-sided fills (directional risk). Paired fills are the cleanest evidence of a real maker edge.

## 6. Simulator

### 6.1 Latency

Feed-receive delay measured in the recorder is not order-acknowledgement latency, which cannot be measured without authenticated orders. Run every simulation under fixed order and cancel delay scenarios of 50, 100, 250, 500, and 1,000 ms, and report how results change. In high-volatility seconds, use the worst scenario for cancels.

### 6.2 Taker fills (control)

Walk the recorded book at the delayed timestamp, consuming levels in order, size-weighted. Apply the market's actual fee rule. Reject if depth is insufficient.

### 6.3 Maker fills

The public feed shows aggregated price levels, so true queue position is unknowable and every result is a bound.

|   |   |   |
|---|---|---|
|Mode|Assumption|Counts as evidence?|
|Pessimistic|Only volume traded at your exact price while your order was active, on the correct token, with direction verified against book changes; no cancellations ahead of you help|Yes|
|Conservative|Limited, explicitly bounded queue reduction|No (sensitivity)|
|Optimistic|Proportional cancellations ahead of you; also a print below your bid|No (sensitivity)|

Cancels also incur latency, and touching your price without volume through your queue is not a fill.

**Inferring trade direction from the book.** Do not depend on the feed's side field. A trade printing at price p on a token hit the bid side if p is at or below the best bid just before the trade, and lifted the ask side if p is at or above the best ask. Resting asks cannot sit at or below the best bid, so this is the starting hypothesis for the pessimistic fill rule, not a proven one. Event ordering, price improvement, complement matching, and book-update timing can all break it; see the confidence levels in section 16.3. Cross-check against the side field and against book-size changes in the first days of data. Also test the YES/NO complement case: a YES buyer can be matched with a NO buyer, so confirm how such trades print on each token before counting them as fills.

### 6.4 Metrics

The headline metric is **fill-conditioned expected value**: the average settlement payout of the fills you would actually get, minus fill price and costs. A bid is not good because the model probability exceeds its price; fills cluster when the market moves against you. Also record markouts of fair value at +1s, +5s, +30s, and settlement; fill rate; PnL per filled share; paired versus one-sided fills; and effective sample size. Markouts diagnose adverse selection, but settlement PnL decides.

### 6.5 Fees and rebates

Maker fees come from the market's actual fee configuration. The base-case maker rebate is $0. A rebate scenario may be reported separately but never used to qualify a strategy. Rebates moved to volume tiers on November 20, 2026, and a small account should expect little or none.

### 6.6 Settlement

Resolve each simulated position with the verified settlement rule and actual outcome, never the Binance price.

## 7. Data recorder (build first)

Record raw first, derive later. Missed market data cannot be recreated.

- **Binance (public, no keys):** trade stream and best bid/ask for BTC/USDT. Add full depth reconstruction (snapshot plus update IDs, resync on gaps) only when you use order-book imbalance. If Binance's feed is blocked from your machine or VM, use its market-data-only hosts, or use Binance's public daily archive for historical trades, or another exchange's public feed.
- **Polymarket (public, no keys):** the Gamma API to discover active BTC Up/Down markets and token IDs, and the CLOB market WebSocket for book snapshots, price changes, trades, and tick-size changes, The Chainlink settlement price cannot be captured live without credentials (Polymarket's real-time stream rejected unauthenticated subscriptions in testing), so use the public dataset for it.
- **Storage:** raw messages in compressed JSON lines, one file per hour per source, as the source of truth. Parsed tables in SQLite or Parquet. Every row carries source_ts and received_ts in UTC. Store the top levels of the book on every update, since queue simulation needs depth. Measure your actual data volume before optimizing storage.
- **Robustness:** auto-reconnect with backoff, explicit gap flags, a logged clock-sync offset, and a feasibility log (section 9). Use an always-on machine, because a sleeping laptop creates holes. A free cloud VM works if Binance's public feed is reachable from that region, but its latency to the venues is not your latency from the Philippines.
- **Target:** with the public dataset in section 7.1, analysis can start in days. Run your own recorder in parallel from day 1 for live-latency realism and a Binance signal, but do not wait on it before starting.

### 7.1 Public dataset shortcut (checked November 28, 2026)

A third-party Hugging Face dataset, polydata5/polymarket-updown-5m-ws, is a raw recording of Polymarket's 5-minute Up/Down order book and trade feed plus the Chainlink price feed, for BTC and six other coins. From its dataset card:

- **Period and format:** August 21 to November 27, 2026, with a new day added daily. Each frame is stored exactly as received with a local receive timestamp. Files are per day and per coin (for example BTC_clob and BTC_rtds). The whole dataset is about 607 GB across all coins, so download by day.
- **Contents:** order book snapshots, price changes, trades, tick-size changes, and the Chainlink price with 30- and 60-second TWAPs.
- **Coverage:** BTC order book data covers about 79% of minutes overall, but close to 100% from September 10 onward, except about two days around October 12 to 14 and a partial day on November 1. Use the per-day coverage table and manifest to choose clean days.
- **License and access:** CC-BY-4.0 for the compilation, with upstream data still subject to Polymarket's terms. Access needs a free Hugging Face login and accepting its conditions.

**Limits to plan around:**

- It is third-party and unaudited. Before relying on it, confirm that replaying book updates reproduces the next snapshot, and compare a few hours against your own live recording.
- The collector reconnects at every 5-minute rollover, so the first 0.5 to 12 seconds of each market can be missing. That affects the opening reference price and early-window quoting.
- Timestamps are the collector's local receive time from an unknown location, so latency is not yours.
- There is no continuous Binance price, only Chainlink (about one update per second). You can test lead-lag against Chainlink, which is the settlement source. A Binance signal needs Binance's own historical files (check what its public data archive offers for spot trades) or your own recorder.
- Only 5-minute markets are covered, not 15-minute.
- The period spans the November 20 fee change, so split results by fee regime.
- It records the same aggregated price levels as the live feed, so queue position is still unknowable and fill results remain bounds.

**How to use it without fooling yourself:**

- Fix the train/holdout split by date before looking at outcomes. Keep the most recent clean days (about the last 25%) sealed until Phase 3.
- Because new days are published daily, days after your freeze date work as a forward test.

**Storage plan (you do not need the 607 GB):**

- Download only BTC_clob and BTC_rtds, one UTC day at a time. The manifest file in the dataset lists each day's file sizes, so check it before downloading. As a rough estimate, the 607 GB spread over seven coins and about 90 days suggests on the order of 1 GB per coin per day, so a 5-day sample is single-digit GB and 60 BTC days is several tens of GB. These are estimates; the manifest has the real numbers.
- Process each day as you go: replay the book, keep only the top 5 price levels, trades, and the Chainlink price, write compact Parquet, then delete the raw file. That typically shrinks the data by a large factor.
- Start with a small sample (about 5 clean days) to build and test the pipeline and run the lead-lag test. Add days only if it passes.
- If your Mac lacks space, use an external drive.

### 7.2 Findings from the first ingest (November 29, 2026)

**Pre-flight checks (done):** the geoblock endpoint returned blocked: false for country PH. The Binance market-data stream and the Polymarket CLOB market stream both connected. Polymarket's real-time stream connected but rejected subscriptions, and its reference prices need keys, so live Chainlink capture is not available. The public dataset has it.

**Market facts read from the API:** fee coefficient 0.05, taker-only, exponent 1 (maker rebate logged, not used); tick size 0.01; minimum order 5 shares. At a price near 0.485, one minimum order costs about $2.43 against the $0.50 per-order cap at $50, so live trading under the strict rules is infeasible. Unit-share research is unaffected.

**Settlement reference:** the 60-second TWAP start reference matched actual outcomes in 99.79% of windows (1,424 of 1,427) over 5 days, versus 92.01% for a spot start. The two definitions disagree on 115 windows, and TWAP is right on 113. The 3 residual misses have margins around 0.002% with 1 to 2 second timestamp offsets.

**Book replay (2026-09-19, 640,185 gap-free checkpoints):** 96.70% match exactly. Every mismatch is a size overstatement: the replay misses reductions that the snapshot shows. 98.5% of mismatches are mid-window, so rollovers are not the cause. Only about 1.2% of differing levels have a trade at that price or its complement, so matched-pair trades are not the main cause. About 98.8% of differences appear in neither the price-change stream nor the trade stream.

- Treat each snapshot as an authoritative re-anchor and flag unreconciled differences explicitly.
- Apply the complement-trade fix only if it measurably improves the exact-match rate.
- Never use replayed sizes for fill simulation until replay is near-exact, or the errors are shown to lie outside the top of the book.
- Still to break down: mismatches by distance from the best bid and ask, time since the last snapshot, and duplicate or out-of-order frames.

**Binance archive:** https://data.binance.vision/data/spot/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-{YYYY-MM-DD}.zip. The CSV has no header. Fields are trade ID, price, quantity, first and last trade ID, timestamp in microseconds, buyer-is-maker, and best-match. There is no receive timestamp and no checksum file, so verify downloads by size.

**Timestamp rule for archival Binance data (replaces the received_ts-only rule there):**

- Align venues on exchange timestamps (Binance microseconds converted to milliseconds, CLOB milliseconds), not on the collector's clock.
- Treat a Binance trade as available at its exchange time plus an assumed delay, and test delays from 50 ms to 1 second.
- Estimate the collector's clock offset from the lowest values of receive time minus CLOB timestamp. Run the lead-lag test across a range of offsets so a clock error cannot create or destroy the result.
- Chainlink timestamps are whole seconds, so Binance trades are the better signal for the 0.5 and 1 second horizons. Use Chainlink as the settlement price and as a cross-check on the shared clock.
- Archival Binance data is trades, not mid-prices, so state this difference whenever results are reported.

**Other sources (not tested):**

- A research dataset (arXiv, covering trades through April 2026) reports ground-truth trade direction from on-chain fill events, and finds that standard trade-direction classifiers such as the tick rule are near random on Polymarket. Use it, or on-chain fills, to validate the book-inferred direction rule in section 6.3 instead of assuming it works.
- Other datasets (on-chain trade histories, tick-level archives) and paid or keyed APIs with backtesting tools exist. I did not check their costs, terms, or whether they cover the 5-minute markets.

## 8. Statistics and validation

### 8.1 Sample size

A binary share has payoff standard deviation up to about 0.5, so the standard error of average PnL per share is about 0.5 / sqrt(N_eff), where N_eff is the number of effectively independent trades.

|   |   |
|---|---|
|Edge to detect|Approx. N_eff at 2 standard errors|
|5 cents|about 400|
|2 cents|about 2,500|
|1 cent|about 10,000|

Overlapping windows share the same BTC move, so N_eff is smaller than the raw trade count. Use block bootstrap by market window or day, and report confidence intervals.

### 8.2 Probability quality

- Compare model against the Polymarket mid-price on the same timestamps using Brier score and log loss, as a paired difference (market minus model) with a confidence interval.
- Draw reliability (calibration) curves by predicted-probability bin.
- Split results by volatility regime, time to settlement, spread, and depth.

### 8.3 Lead-lag gate (run first)

Before building any fill simulator, test whether Binance moves lead Polymarket quotes. Regress the future change in Polymarket mid over 0.5, 1, 2, and 5 seconds on the current gap (model probability minus market mid). Continue only if the slope is significantly positive on the training data, with block-bootstrap confidence intervals, and the predicted move exceeds half the spread plus fees (section 16.4). This needs only a few days of data, so run it in week 2 and stop early if it fails.

### 8.4 Process discipline

- Chronological split: tune on the earlier clean days, freeze all parameters, then test once on the held-out most recent days (about 25%), with the split fixed by date before looking at outcomes. Use rolling chronological tests inside the training period.
- Pre-register hypotheses and parameter ranges. Limit the number of variants tried.
- No look-ahead: features at time t use only data received before t (received_ts, not source_ts).
- Log all signals, including those blocked by risk limits.
- Results must hold under pessimistic fills, conservative latency, and zero assumed rebate.

## 9. Risk limits and capital feasibility

Use the same limits in paper mode that you would use live.

|   |   |
|---|---|
|Parameter|Value at $50 capital|
|Max per order|1% of capital = $0.50. If below the venue minimum, reject the order and log the market as infeasible; never raise the limit to force a trade|
|Max concurrent exposure|4% = $2|
|Max daily loss|2% = $1|
|Max weekly drawdown|5% = $2.50|
|Leverage|None|

**Expect most markets to be infeasible at $50.** The order book API reports a per-market minimum order size in shares (the docs example shows 5), so near a 50-cent price one minimum order costs about $2.50, five times the $0.50 limit, and the strict rules would block every order. That is a finding, not a bug: log the share of infeasible markets, keep evaluating the strategy per share, and decide later whether to add capital or stop.

**Automatic protections:** pause on stale data from either feed, wide spreads, thin depth, API disconnects, reference-price anomalies, or ambiguous rules, and cancel all simulated resting orders when a feed goes stale.

## 10. Phased plan with gates

|   |   |   |
|---|---|---|
|Phase|Work|Gate to continue|
|0. Setup and data check (days 1 to 3)|Run the two pre-flight checks (section 15); download a few clean days of the public dataset (section 7.1); confirm book replay reproduces snapshots; confirm the settlement definition in the market rules; fix the train/holdout split before looking at any outcomes|Dataset passes integrity checks; settlement definition confirmed|
|1. Lead-lag and model analysis (weeks 1 to 2)|Lead-lag test first, then the four-model comparison against the market benchmark, on training days only|Lead-lag slope significantly positive and predicted move above half the spread plus fees; model beats market price out of sample with confidence interval above zero; book data used is in the verified state (section 16.2)|
|2. Simulator (weeks 2 to 4)|Latency scenarios, maker fill modes, fill-conditioned EV, markouts|Maker variant profitable under pessimistic fills, zero rebate, at the 500 ms scenario, on the training days|
|3. Frozen holdout (weeks 4 to 5)|One run on the held-out most recent days (about the last 25%), opened for the first time|Positive net expectancy with confidence interval excluding zero; non-negative markouts|
|4. Forward test (2 to 4 weeks or more, gated by effective sample size)|After freezing parameters, evaluate on days published after the freeze date, and optionally on your own recorder for live-latency realism. No parameter changes|Results match holdout expectations; required N_eff reached; at least one high-volatility stretch included|
|5. Decision|Review everything|Only then consider a real-money pilot (section 12)|
||||

## 11. Kill criteria

Stop or redesign if any of these happens:

- The lead-lag slope is not significantly positive.
- The model cannot beat the market benchmark.
- The maker variant loses under pessimistic fills, or fill-conditioned EV is negative.
- Profit exists only with an assumed rebate or only under the fastest latency scenario.
- The held-out result is indistinguishable from zero.
- Too few markets are feasible at your capital after minimum order size and tick size.
- Data gaps or settlement uncertainty make results unreliable.

A stop at any gate is a valid result.

## 12. Before any real money

None of this is enabled in the research phase. If every gate passes:

- **Jurisdiction and terms:** as of November 28, 2026 the Philippines is not on Polymarket's official geoblock list, but that does not make prediction markets clearly legal or regulated there. Check polymarket.com/api/geoblock from your own connection, read the current terms on automated trading, and check local rules and taxes before opening an account.
- **Pilot scale:** an amount you can fully lose, at venue-minimum size, for a defined number of trades.
- **Key hygiene:** a dedicated wallet with only the pilot funds, no reused keys, no secrets in a repository.
- **Compare live to simulation:** if live fills, fees, and markouts diverge materially, stop and recalibrate.
- **Records and taxes:** keep trade records and check local tax treatment.

## 13. Project layout

```
crossedge/
  recorder/    # Binance + Polymarket collectors, reconnect logic, raw writers
  data/        # raw/*.jsonl.gz, parsed sqlite or parquet
  analysis/    # lead-lag test, models, calibration, baseline comparison
  sim/         # latency scenarios, fill modes, markouts, settlement
  config/      # parameters (frozen after Phase 2)
  tests/       # fill logic, settlement, no-look-ahead checks
  README.md
```

Python with httpx, websockets, pandas, NumPy, SciPy, and pytest is enough. Add a dashboard only after the analysis works.

## 14. Verification status (checked November 28, 2026)

- **Taker fee formula (verified in Polymarket's docs):** fee = shares x rate x p x (1 - p). Makers pay no fee. A change effective November 20, 2026 sets the BTC 5- and 15-minute up/down coefficient to 0.05 and other crypto markets to 0.01 (earlier docs listed 0.07 for crypto). Read each market's fee parameters from the API at runtime; never hardcode them.
- **Maker rebates (verified, but incomplete):** they moved from daily pools to volume tiers on November 20, 2026. The higher tiers I saw need millions of dollars of weighted volume. I did not see the lowest tiers, so check them, but keep the base case at $0.
- **Minimum order size and tick size (verified to exist per market):** the book API returns min_order_size in shares and a tick size from 0.1 down to 0.0001. Tick size can change while a market is live, so record the tick-size-change events.
- **Settlement source (verified for BTC 5-minute markets):** a Chainlink BTC/USD data stream, per the market rules. A TWAP stream is named in at least one exchange's description of the market, so confirm the exact stream in each market's rules. Correction from testing: Polymarket's real-time stream rejected unauthenticated subscriptions, so the live price is not available without keys. The public dataset includes the Chainlink feed.
- **Post-only orders (verified):** supported for GTC and GTD limit orders. A post-only order that would cross the spread is rejected.
- **Trade feed aggressor side (not resolved):** last_trade_price events carry a side field, but the docs I read do not say whether it is the taker's side. Do not rely on it: infer direction from the book (section 6.3) and use the field only as a cross-check, accepted only if it agrees with the book-inferred direction in nearly all trades during the first days of data. On-chain fill events, which I believe name maker and taker, are a possible ground-truth backup (unverified).
- **SDK (updated):** the official docs now point to py-clob-client-v2 and a unified SDK, and the older client was reportedly archived. A read-only recorder can use the raw WebSocket and REST endpoints with no SDK.
- **Binance reachability (partly verified):** Binance returns HTTP 451 from restricted locations, and forum reports say many cloud and US-detected IP ranges are blocked. Binance documents market-data-only hosts (data-api.binance.vision, data.binance.com, and wss://data-stream.binance.com). Test from the exact machine before relying on it. Running the recorder at home avoids cloud-IP blocks but brings back sleep gaps. Alternatives are Binance's public archive for history or another exchange's public feed, which changes the claim from Binance leads to spot leads. Pre-flight result: the Binance market-data stream connected.
- **Server location:** Polymarket's docs list primary servers in eu-west-2 and name eu-west-1 as the closest non-georestricted region. Worth knowing if you pick a cloud region for latency.
- **Philippines (partly verified):** not on Polymarket's official geoblock list at the time of checking. Third-party sources conflict on details, and the legal status of prediction markets there is unclear. Confirm with the geoblock endpoint from your own connection and read the current terms. The research phase uses only public, read-only data and no account. If the check shows you are blocked, do not use a VPN to get around it; the project then stays research-only.

## 15. Next tasks

Phase 0 is done on 5 training days; results are in section 7.2. Do these in order, and do not start the lead-lag test until all four are finished: (1) confirm the TWAP start reference on 3 more training days; (2) finish the replay mismatch breakdown (section 7.2); (3) build and test the TWAP-aware probability model against the Monte Carlo grid in section 16.1 (tests first); (4) estimate the collector clock offset and fix the availability-time rule for Binance data. The live recorder is optional and runs in parallel.

**Two five-minute checks before writing code:**

1. Request https://polymarket.com/api/geoblock from your own connection and note the result.
2. Test whether Binance's public stream (and Polymarket's real-time data stream) connects from the machine that will run the recorder.

If either check fails, adjust the data source or keep the project research-only, then continue.

## 16. v2.2 additions (from an outside review, checked by me)

### 16.1 TWAP-aware probability model

Units: sigma is per-second log volatility, tau is seconds remaining, K is the known start TWAP, S_t is the current Chainlink price, and A_obs is the mean of the Chainlink prices already observed inside the ending 60-second window (weighted by elapsed time).

```
tau > 60:   m = S_t                                          V = tau - 40
tau <= 60:  m = ((60 - tau)/60) * A_obs + (tau/60) * S_t     V = tau^3 / 10800

z = ln(m / K) / (sigma * sqrt(V))        P(Up) = Phi(z)
```

Where the V values come from: for tau > 60 the whole ending window is in the future, and an average of Brownian motion over a window of length 60 starting tau - 60 seconds ahead has variance sigma^2 * ((tau - 60) + 60/3). For tau <= 60 only the last tau seconds are unknown, contributing (1/60)^2 * sigma^2 * tau^3 / 3. The two cases agree at tau = 60 (both give 20). These are arithmetic-Brownian approximations in log units; over a few minutes the lognormal difference should be tiny, but the tests must confirm that.

**Required tests before the module is used in any signal:**

- Simulate paths at 1-second steps (at least 100,000 per case) for tau in 300, 240, 180, 120, 60, 30, 10, and 1 seconds, with several values of ln(m/K) including near zero. Analytical P(Up) must match the simulated frequency within 3 Monte Carlo standard errors.
- Handle ties: equality counts as Up, so near-tie behavior depends on the price grid. Test it with a discrete-price simulation.
- On training days, compare predicted probabilities with actual outcomes by tau bucket (calibration). Chainlink updates about once per second and BTC has jumps, so expect the model to be overconfident in late windows. Measure by how much.

### 16.2 Book data-quality states

The replay is 96.70% exact on the one day checked, and the cause of the other 3.30% is unknown. Tag every book state and restrict its use.

|   |   |   |
|---|---|---|
|State|Meaning|Allowed use|
|Verified|Replay matches the latest authoritative snapshot at the best bid, best ask, and top 5 levels|Queue and fill research|
|Degraded|Best levels match but deeper levels differ|Signal research only|
|Invalid|Best bid or ask, or relevant depth, differs|No execution simulation|

The mismatch report must show: difference at the best bid, at the best ask, within the top 5 levels, outside the top 5, time since the last snapshot, and whether the mismatch changes the queue-ahead estimate. Also investigate whether the collector is missing event types, not only whether the replay logic is wrong.

### 16.3 Trade-direction confidence levels

|   |   |   |
|---|---|---|
|Level|Evidence|Use|
|Confirmed|Ground-truth on-chain maker and taker data|Pessimistic fills|
|Probable|Trade price and the synchronized pre-trade book agree|Pessimistic fills, only after validation against confirmed data|
|Unknown|Conflicting, incomplete, or ambiguous|Never counted as a fill|

Validate the book-inferred rule against a ground-truth source, after checking that the source covers the same market type and matching mechanism.

### 16.4 Lead-lag: predictive and tradable

A statistically real move can be too small to trade. Report two results:

- **Predictive:** does the gap predict the future Polymarket mid change, with block-bootstrap confidence intervals?
- **Tradable (cheap Phase 1 version):** does the predicted move exceed half the spread plus fees? The full test is fill-conditioned EV in Phase 2.

Require the effect to survive at the 500 ms latency scenario. Report slower scenarios (up to 1,000 ms) as stress tests, not requirements, because a signal at a 0.5 to 1 second horizon cannot be expected to survive a 1 second delay. Use block lengths at least as long as the longest forecast horizon, and non-overlapping samples or a serial-correlation correction, since overlapping observations are correlated.

### 16.5 Volatility estimator

```
sigma_per_sec^2 = sum(r_i^2) / sum(dt_i)       r_i = ln(M_i / M_{i-1}), dt_i in seconds
```

- Reject stale mid-price observations, never interpolate across long gaps, and never treat a missing quote as unchanged.
- Record the actual sampling interval, and compare against a fixed-interval resampled series.
- Evaluate EWMA as a separate variant.
- Keep volatility and tau in seconds.

### 16.6 Inventory and pair reporting

- Keep the normalized q in [-1, 1] for the quote formulas. Also track net shares (YES minus NO) and gross collateral exposure (YES price times YES shares plus NO price times NO shares) separately, because a neutral position can still tie up a lot of collateral.
- Report paired fills and unpaired positions together: completed pairs, unpaired positions, average cost per pair, collateral tied up, time to complete a pair, and settlement PnL for the whole portfolio. Small locked gains on pairs can be wiped out by unpaired losses.

### 16.7 Prediction records

Every model prediction carries market ID, prediction time, Binance data age, Polymarket data age, settlement-reference status, book-integrity state, and model version. If any required item is missing, mark the prediction invalid. Never substitute stale or reconstructed data silently.

### 16.8 Extra gates and clarifications

- **Benchmarks:** keep two. The Polymarket mid-price is the forecast benchmark, and the executable bid and ask including costs is the trading benchmark.
- **Capital feasibility** (minimum order size against risk limits) is a gate for any live decision only, not for the research phases.
- **Lead-lag gate:** pass requires both the predictive and the tradable results, wi sth data in the verified book state.
- **Execution order stays:** settlement verification, book integrity, TWAP model, time availability, lead-lag, then the maker simulator.