# CrossEdge v2.0 Open Issues — Phase 0

- **Opened:** 2026-12-19 UTC
- **Status:** **resolved by user decisions on 2026-12-19 UTC** (Phase 1 implementation in progress). The original questions are preserved below; the applied resolutions are in "Phase 1 decision resolutions" at the end of this file. No legacy code, data, or reports have been altered.
- These are the data, metadata, and scope ambiguities that Section 0.3 of `docs/MASTER_SPEC_V2.md` says to stop on and document. Proposed resolutions are recommendations only; none has been applied to code or data.

---

## ISSUE-001 — Raw CLOB archives for training days are missing; replay cannot be re-verified from source

**Severity:** high (data integrity / reproducibility)

**Observed evidence**

- `data/raw/2026-09-15` through `2026-09-19` each contain only `BTC_rtds.jsonl.gz` and `BTCUSDT-aggTrades-<date>.zip`.
- No `BTC_clob.jsonl.gz` raw archive exists for any of those five days, nor for `2026-11-28`.
- Parsed `book_updates.parquet` exists for the five training days, but `ingest/book_replay.verify_replay()` must read the raw CLOB frame stream to verify delta replay.
- Legacy README/SPEC report only **96.70%** exact snapshot reproduction from that raw stream; mismatches were predominantly unexplained size overstatements, with complement-pair effects not fully established.
- The missing raw CLOB is partly explained by `ingest/convert.py:88` defaulting to `delete_raw=True` (the script CLI defaults to keeping raw unless `--delete-raw` is passed).

**Why it blocks clean Phase 1/2 work**

The v2.0 spec requires raw-event preservation as the source of truth and verified replay on recorded data. Existing parsed `book_updates` rows contain only top-5 levels and summaries, not the full delta stream, so no independent replay check is possible from local files today. The 2026-09-22/23 days referenced by legacy reports are also absent from `data/parsed`, so those reports are not fully reproducible from local data alone.

**Options / question**

- **(A, recommended if the public dataset is still accessible)** Re-download only the missing `BTC_clob` raw files for the selected non-holdout training days (e.g. 2026-09-15–19), keep existing parsed data untouched under a new raw path or with checksums, and run a fresh verification. Do not delete or overwrite any existing file. This needs no look at sealed holdout dates.
- **(B)** Proceed with parsed snapshots only; label replayed sizes as `unverified` and do not use replay-derived depth for fill simulation until verified.
- **Question:** approve A / B, and confirm whether Hugging Face access is available for the non-holdout dates. (No holdout date is requested.)

---

## ISSUE-002 — Final holdout / walk-forward split for v2 needs sign-off before test-period work

**Severity:** high (pre-registration / research integrity)

**Observed evidence**

- `config/holdout.json` declares `holdout_start: 2026-11-01`, `holdout_end: 2026-11-27`, 27 dates, note: `"Sealed until Phase 3. The downloader refuses every date in this range; do not read these data before the holdout is opened."`
- No parsed or raw data directories exist for any holdout date in the current local tree (only 2026-09-15–19 and 2026-11-28 are present), so the holdout is untouched.
- `docs/MASTER_SPEC_V2.md` Sections 1.4 and 12 require chronological walk-forward validation (illustrative 60% train / 20% validation / 20% final test), purged/embargoed overlapping windows, and a committed `docs/PREREGISTRATION.md` before any final-test analysis.
- The existing `config/twap_start_reference.json` already references 2026-09-21–23 and legacy reports use 2026-09-22–23 as test data; those dates are not in `data/parsed` currently. They are legacy artifacts, not a v2.0 split.

**Why it matters**

Opening or redefining the final test after seeing any outcomes would violate the project's pre-registration/no-look-ahead rules. We need a written split policy before Phase 1 data expansion and before `docs/PREREGISTRATION.md` is created.

**Recommended resolution**

Keep `2026-11-01` through `2026-11-27` sealed as the v2.0 final holdout; use non-holdout dates before 2026-11-01 for train/validation with purging at window boundaries, and commit `docs/PREREGISTRATION.md` in Phase 7 before touching the holdout. Do not alter `config/holdout.json` without explicit approval.

**Question:** confirm that (a) the existing Nov 1–27 range remains the sealed final test, and (b) which non-holdout date range may be downloaded/used for development and validation. Should Phase 1 avoid downloading dates after 2026-11-01 entirely until Phase 7? (Recommended: yes.)

---

## ISSUE-003 — Historical market rule text is weaker than current live rule text; per-market verification needed

**Severity:** high (settlement correctness)

**Observed evidence**

- Current live Gamma markets (`btc-updown-5m-1797678900` and `-1797679200`, retrieved 2026-12-19 UTC) explicitly say: *"60-second time-weighted average price (TWAP) of Bitcoin, generated by Chainlink, at the end of the specified time range is greater than or equal to the 60-second TWAP at the beginning of that range"*; equality resolves Up; stream URL is `btc-usd-twap-60s-streams`; `cryptoMarketConfig.twapLookbackSeconds = 60`. See `docs/FACT_REGISTER.md` rows 1–4.
- Existing `data/phase0_summary.json` market (slug `btc-updown-5m-1795884000`, 2026-11-28) stored `start_reference_rule = "price at the beginning of the range (capture method not specified)"`; `recorder/discovery.py:106` therefore hardcodes `start_reference_price = False` and excludes all markets.
- Supporting empirical evidence in `config/twap_start_reference.json`: TWAP start matched `2282/2287` (99.7814%) vs spot start `2110/2287` (92.2606%) on 8 days; its method uses raw RTDS payload timestamps and Gamma outcome prices. Five residual misses are near-equality cases. However, some days referenced by that config (2026-09-21–23) are absent from current `data/parsed`, and the legacy rules text in parsed metadata is not explicit enough to verify the opening reference for every historical market.

**Why it matters**

The settlement engine must distinguish a primary-source-verified rule from an empirically supported assumption. Applying the current live text retrospectively to older markets could silently mislabel outcomes if Polymarket changed wording or mechanics.

**Recommended resolution**

- For current/future markets: verify rule text and metadata per market at discovery; set `strike_reference` and `settlement_model = twap60_final_window` only when `twapEnabled`, `twapLookbackSeconds == 60`, stream URL, and explicit TWAP-at-beginning wording are present.
- For legacy data: preserve `settlement_rule_text` and mark `rule_verified` per market. Where the stored wording is insufficient, treat the TWAP-start rule as a clearly labeled configurable assumption (not a verified fact) and report affected counts. The empirical reference result can guide the assumption but does not replace rules text.
- **Question:** approve this per-market policy, and confirm whether legacy 2026-09-15–19 windows should be admitted to v2.0 results with `rule_verified=false` or excluded from headline settlement/EV results until re-verified.

---

## ISSUE-004 — Real-time Chainlink/TWAP data are unavailable under the public-only/no-credential constraint

**Severity:** high for Phase 8 (paper-live observation); medium for historical replay

**Observed evidence**

- Legacy README/SPEC state Polymarket's real-time price/trade channels moved to PolyBolt and require CLOB API credentials; Chainlink/TWAP feeds additionally require a Chainlink API key; unauthenticated subscriptions were rejected in prior testing. The project rule prohibits requesting/storing credentials and prohibits substituting Binance for Chainlink.
- Historical Chainlink and 30/60-second TWAP observations are present in the public dataset; local parsed `price_feed.parquet` contains ~1.26M rows over five training days.
- During this audit, `https://data.chain.link/streams/btc-usd-twap-60s-streams` returned HTTP 429 / Vercel security checkpoint via curl (not evidence of feed content, only that the page could not be used as a direct live subscription source).
- `docs/MASTER_SPEC_V2.md` Section 4.1 says: if real-time TWAP cannot be collected, operate in historical-replay mode and label real-time settlement data unavailable.

**Why it matters**

Engine B and any settlement-aware Engine A need Chainlink reference observations during live observation. Without a public real-time feed, a Phase 8 live run cannot produce trustworthy settlement-aware decisions; emitting DATA_INVALID is correct under the spec, but then Phase 8 paper-live coverage would be limited to plumbing/other feeds.

**Options / question**

- **(A, recommended under current rules)** Historical-replay mode for all settlement-dependent results; Phase 8 paper-live may observe Binance/Polymarket public feeds and must label Chainlink settlement data unavailable and emit `DATA_INVALID` (no PnL/settlement claims) unless a genuinely public, unauthenticated Chainlink feed becomes available.
- **(B)** If the user has a lawful, non-trading public-data source for Chainlink observations, document it first; no trading credentials, wallet keys, or order endpoints may ever be added.
- **Question:** confirm option A/B. Should Phase 8 still run as a data-quality/plumbing comparison even if settlement-dependent engines cannot form valid probability estimates?

---

## ISSUE-005 — Market close timestamp differs between Gamma and CLOB APIs

**Severity:** medium-high (metadata integrity / order expiry / settlement timing)

**Observed evidence (2026-12-19 UTC)**

- Gamma `https://gamma-api.polymarket.com/events?slug=btc-updown-5m-1797678900&limit=1`: `endDate = 2026-12-19T11:20:00Z`; slug epoch `1797678900` = 2026-12-19T11:15:00Z (close = start + 300s).
- Gamma `...slug=btc-updown-5m-1797679200&limit=1`: `endDate = 2026-12-19T11:25:00Z`; slug epoch `1797679200` = 2026-12-19T11:20:00Z (close = start + 300s).
- For both markets, CLOB `https://clob.polymarket.com/markets/{conditionId}` returned `end_date_iso = 2026-12-19T00:00:00Z`, which is midnight UTC and not the 5-minute window close.

**Why it matters**

Using `end_date_iso` for settlement deadlines or order expiry would be off by hours. Even `endDate` should be cross-checked against the slug's implied window and metadata.

**Proposed resolution**

Canonical `settlement_deadline` = Gamma `endDate` (validated to equal slug epoch + 300 seconds and matching stored `startDate` where available); persist both Gamma and CLOB raw values and log any mismatch. Do not use CLOB `end_date_iso` for deadlines without explicit time normalization/approval. **Question:** confirm this canonical rule before Phase 2 settlement tests.

---

## ISSUE-006 — Legacy CLOB base-fee fields conflict with Gamma feeSchedule / docs

**Severity:** medium (fee correctness for order simulation)

**Observed evidence (2026-12-19 UTC)**

- Verified docs (`https://docs.polymarket.com/trading/fees.md`) and Gamma live markets: BTC 5/15-minute up/down taker rate `0.05`, maker rate `0`, formula `fee = C × feeRate × p × (1 - p)`; Gamma `feeSchedule = {exponent: 1, rate: 0.05, takerOnly: true, rebateRate: 0.2}`.
- CLOB `/markets/{conditionId}` returned `maker_base_fee = 1000` and `taker_base_fee = 1000` for both sampled markets; field units/exponent are not explained in the response.

**Proposed resolution**

Use Gamma market `feeSchedule` + current docs table for fee math, store raw CLOB payloads, and ignore legacy base-fee fields until documented otherwise. If Phase 2 finds a mapping (e.g. bps vs exponent), add a regression test and record it in `docs/FACT_REGISTER.md`. **Question:** approve this source hierarchy (docs table + Gamma per-market schedule > undocumented legacy fields).

---

## ISSUE-007 — $50 virtual bankroll vs 5-share minimum vs unit-share research and risk caps

**Severity:** medium (scope of executable vs research results)

**Observed evidence**

- Current sampled live market: `orderMinSize = 5` shares, tick `0.01`; at $0.50/share one minimum order costs ~$2.50–$2.58. Existing legacy feasibility (`recorder/feasibility.py`, `data/parsed/2026-11-28/feasibility.parquet`) applies a 1% per-order cap on $50 = $0.50, so every minimum-size order is `feasible=false` (recording unaffected).
- `docs/MASTER_SPEC_V2.md` Section 7.6 says unit-share research is the primary mode, fractional-Kelly can be a separate report, and non-executable orders must be reported. Section 9.4 says fetch real minimums; if the $50 virtual budget cannot support the minimum, report the order as non-executable and never silently reduce the exchange minimum. Section 10 says virtual bankroll default $50 configurable and separate unit-share research from executable-size simulation.

**Question**

Confirm the v2.0 policy: run unit-share research as primary with explicit non-executable flags, and separately report an executable-size/$50-risk-constrained run using configured caps (without treating paper fills as live realizable). Should the legacy 1% per-order cap (`$0.50`) remain a hard gate for the executable-size report, or only for the legacy feasibility log? Recommended: keep unit-share research primary; in the executable-size report enforce per-order/concurrent/daily/weekly limits from validated config and report nearly all orders non-executable at current minimums.

---

## ISSUE-008 — B1 variance convention: new spec closed form vs legacy 1-second discrete tests

**Severity:** medium (model correctness; blocks Phase 4)

**Observed evidence**

- `docs/MASTER_SPEC_V2.md` Section 7.1 defines B1 for `tau = T - t <= 60` as normal with `mean = (A + S_t*(T-t))/60`, `variance = sigma_s^2 * S_t^2 * (T-t)^3 / (3*60^2)`, `p = Phi((mean - K)/sqrt(variance))`; for `tau > 60`, the same general case before the window starts is required; every closed form must be verified against Monte Carlo.
- Legacy `analysis/twap_model.py:36-40,62` uses `_sampling_variance` (`tau(tau+1)(2tau+1)/21600` for `tau<=60`, `(tau-60)+73810/3600` for `tau>60`) and `z = ln(m/K)/(sigma*sqrt(V))`, not the spec's continuous variance and arithmetic-price normal z. Its tests (`tests/test_twap_model_proposed.py`) were built to match a 1-second-step Monte Carlo; they are not the v2.0 B1 implementation.

**Proposed resolution**

Implement B1 in the new package exactly from the spec's continuous-time formula (and derive/verify the pre-window general case). Verify against a fine-grid or exact Gaussian Monte Carlo under explicit stated approximations; document discretization error and tolerance. Retain legacy `analysis/twap_model.py` and reports as untouched historical artifacts, not as the authoritative v2.0 pricer. **Question:** approve this migration decision before Phase 4.

---

## Phase 1 decision resolutions (2026-12-19 UTC)

The user approved Phase 0 and issued the following binding resolutions for the seven decisions. They are applied to `docs/PREREGISTRATION.md` v1.0 and govern all later phases.

| Issue | Status | Approved resolution and implementation consequence |
|---|---|---|
| **ISSUE-001** (raw CLOB archives) | **Resolved — option A** | **Raw CLOB policy (D2):** re-download raw `BTC_clob` archives for non-holdout training dates `2026-09-15..19` and `2026-11-28`, preserve them in new v2 raw-archive storage with provenance/checksums/line-count validation, and verify labels and book depth from raw source. Never overwrite or delete legacy raw/parsed files. |
| **ISSUE-002** (holdout / split) | **Resolved** | **Holdout seal (D3):** `2026-11-01..27` remains strictly sealed until final evaluation. Phase 1 uses only non-holdout dates and all v2 entry points use a fail-closed guard. Pre-registration is recorded in `docs/PREREGISTRATION.md` v1.0; final-test thresholds freeze before holdout access. |
| **ISSUE-003** (historical rule text) | **Resolved — D4 applies** | **Legacy markets (D4):** retain legacy markets in training with `provisional_start_ref=True`, 60-second Chainlink TWAP start rule, equality resolves Up (`W_T >= K`). Report stratified metrics for the provisional legacy stratum alongside verified markets; do not silently pool them into the verified headline result. |
| **ISSUE-004** (live Chainlink unavailable) | **Resolved as scope constraint** | **Engine B oracle scope (D5):** public-only; Engine B uses a 60-second rolling TWAP proxy synthesized from public Binance + Coinbase spot streams plus a strict spot-vs-TWAP strike-agreement filter. The proxy is not a settlement source; archived Chainlink remains the settlement reference, and unavailable real-time settlement data yields `DATA_INVALID` without substituting spot feeds. |
| **ISSUE-005** (close timestamp source) | **Resolved — D1** | **Source hierarchy:** Gamma API exact round close timestamp (`endDate`, validated against slug epoch + 300s) is authoritative. CLOB `end_date_iso` is banned from close-time and settlement-deadline calculations; preserve both raw payloads and log disagreements. |
| **ISSUE-006** (legacy CLOB base fee) | **Resolved — D1** | **Source hierarchy:** Gamma `feeSchedule` plus verified docs formula (per exponent) is authoritative. CLOB legacy `maker_base_fee`/`taker_base_fee` values (observed as `1000`) are banned from fee calculations. Preserve raw CLOB payloads and log disagreements. |
| **ISSUE-007** ($50 budget / minimums) | **Resolved — D6** | **Sizing and risk policy:** output both the 1-share unit-edge research table and a $50 bankroll executable-size risk report enforcing the 5-share minimum order size and 0.01 tick size (fetched per market) plus risk caps. Log non-executable orders; never reduce minimums, never treat paper fills as live-realizable. The legacy 1% per-order cap ($0.50) remains a hard gate for the executable-size report. |
| **ISSUE-008** (B1 formula) | **Resolved — D7** | **B1 model formula:** replace legacy `analysis/twap_model.py` B1 variance/z-score conventions with the v2.0 spec formula and verify via Monte Carlo tests before use. Legacy `analysis/twap_model.py`, its tests, and reports remain untouched historical artifacts. |

Additional issue discovered while applying D1/D5: live Chainlink streaming remains unavailable under public-only access; this is carried as an explicit runtime limitation and labeled in reports rather than worked around with credential access or spot substitution.

---

## ISSUE-009 — Phase 4 holdout raw archives are absent locally and gated upstream

**Severity:** blocker for the approved one-shot Phase 4 final holdout evaluation

**Opened:** 2026-12-20 UTC

**Status:** closed as blocker — option C selected; Phase 4 closed as `BLOCKED_DATA_UNAVAILABLE`, no verdict, holdout remains sealed

**Observed evidence**

- The local v2 raw-archive tree contains only `2026-09-15..19` and `2026-11-28`. It contains no `2026-11-01..27` directory, `BTC_clob.jsonl.gz`, or `BTC_rtds.jsonl.gz`.
- The local Hugging Face cache snapshots likewise contain only September dates and `2026-11-28`; no holdout archive blob is present. The cached dataset manifest lists the holdout files and metadata (54 files total: 27 days × `BTC_clob` + `BTC_rtds`; 120,169,167,402 bytes total), but metadata is not raw data.
- Unauthenticated metadata requests to the dataset API succeed (`gated: auto`, `private: false`, license `cc-by-4.0`, dataset revision `3ae371644e57bd92ddd783367f3118025c12281c`), and the tree listing confirms the holdout files exist upstream.
- Unauthenticated `HEAD` requests to the file resolver for holdout archives return `401 GatedRepo` with: “Access to dataset polydata5/polymarket-updown-5m-ws is restricted. You must have access to it and be authenticated to access it. Please log in.” Tested on `2026-11-01/BTC_clob.jsonl.gz` and `2026-11-27/BTC_rtds.jsonl.gz`.
- Public unauthenticated Gamma API metadata for historical markets is reachable by slug, but it cannot reconstruct the missing historical CLOB book stream or the archived Chainlink RTDS settlement observations.
- This matches the Phase 1 precedent for `2026-11-28/BTC_rtds.jsonl.gz`: gated upstream files were not fetched with credentials. The local Hugging Face login/token files were not read or used.
- Disk space is not the blocker: approximately 239 GiB is available locally, while the 54 holdout archive files total about 112 GiB compressed.

**Why this blocks Phase 4**

Running the approved single frozen evaluation over all 27 holdout dates requires the verified raw `BTC_clob` and `BTC_rtds` archives for every date. Without them, no `collect_day` replay, settlement labels, Engine A/B decisions, fills, evaluator verdicts, unit-edge table, or `$50` risk report can be produced. Substituting spot prices for Chainlink settlement, synthesizing missing history, or reusing training-day records would violate the pre-registration and the no-invention rule. No Phase 4 holdout evaluation has been run and no holdout metrics exist.

**Options / question**

- **(A, preserves current constraints)** User provides the 54 verified holdout raw archive files in a local directory or a public unauthenticated source/location, and confirms where they are; then Phase 4 can proceed under the existing public-unauthenticated policy.
- **(B, requires explicit constraint amendment)** User explicitly authorizes the existing local Hugging Face login to be used by the Hugging Face CLI solely to download this CC-BY-4.0 gated dataset (without exposing or copying token contents). This would amend the current “no credentials / authenticated endpoints” constraint and must be stated explicitly.
- **(C)** Keep the holdout sealed and record Phase 4 as blocked/data-unavailable, with no final verdict.

**Question:** choose A, B, or C. If A, provide the local path or public unauthenticated URL for the holdout `BTC_clob`/`BTC_rtds` files. If B, explicitly authorize use of the existing local Hugging Face login for the dataset download. Do not use option B implicitly.

**Resolution (2026-12-20 UTC):** User selected **option C**. The holdout remains sealed; Phase 4 is closed as `BLOCKED_DATA_UNAVAILABLE` with **no verdict**. No holdout evaluation, code, or result artifacts were produced. See `docs/PHASE4_FINAL_REPORT.md`.
