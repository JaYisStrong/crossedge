# CrossEdge v2.0 — Phase 4 Final Holdout Evaluation Status

- **Date:** 2026-12-20 UTC
- **Status:** `BLOCKED_DATA_UNAVAILABLE`
- **Holdout:** `2026-11-01..27` remains sealed and unread by any evaluation
- **Verdicts:** none — no engine verdict is issued
- **Mode:** paper-only research; public unauthenticated data only

## 1. Closure decision

The approved one-shot Phase 4 evaluation could not run because the 54 required holdout raw archive files are absent locally and upstream access is gated.

Per user decision on 2026-12-20 UTC:

- **Option C selected:** keep the holdout sealed and close Phase 4 as blocked with no verdict.
- No Phase 4 holdout evaluation was executed.
- No Engine A or Engine B verdict is emitted. In particular, this is **not** a substitute `INSUFFICIENT_EVIDENCE` verdict.
- No Phase 4 code, JSON report, Markdown result report, unit-edge table, or `$50` executable-size risk report was produced.

The blocker and resolution are recorded in `docs/ISSUES.md` as `ISSUE-009`.

## 2. Frozen inputs preserved

| Input | SHA-256 | State |
|---|---|---|
| `config/holdout.json` | `f1c1efec601f4a8c27203b203c057e76760df82320752b446ac19c2821f1d60e` | Unchanged; holdout remains sealed |
| `config/v2/calibration/validation_2026-09-18.json` | `efe189baee7d58ea3c30e0f4aecce06a055d859cd3c9dcfbe55f732361a67042` | Unchanged; accepted as-is |

No change was made to `min_observations=100`, the central-bucket `calibration_sample_too_small` behavior, the frozen Engine A `A0` selection, the frozen Engine B `volatility_multiplier` `1.5`/df `6.0` selection, frozen per-bucket gates, or fill Platt parameters (`intercept=-195.97637909689536`, `slope=9.424530904917793`, `count=536`).

## 3. Data blocker evidence

- Local v2 raw archives contain only `2026-09-15..19` and `2026-11-28`; no `2026-11-01..27` directory or `BTC_clob.jsonl.gz`/`BTC_rtds.jsonl.gz` holdout archive exists.
- Local Hugging Face cache snapshots likewise contain only September dates and `2026-11-28`.
- The upstream dataset metadata is publicly visible (`polydata5/polymarket-updown-5m-ws`, revision `3ae371644e57bd92ddd783367f3118025c12281c`, license `cc-by-4.0`, `gated: auto`) and lists the holdout files.
- The cached manifest lists 54 holdout archive files totaling `120,169,167,402` bytes (`111.92 GiB`; 27 days × `BTC_clob` + `BTC_rtds`), but the archive blobs are not present locally.
- Unauthenticated file requests for holdout archives return `401 GatedRepo`: access is restricted and requires authentication under the dataset's gated conditions.
- Local Gamma metadata cache contains only the five September training days (`1,440` files); no holdout metadata cache was added.
- No Hugging Face token, login, credential, or authenticated endpoint was read or used.
- The holdout was not replayed, analyzed, or used to generate any metric.

## 4. Repository and guard checks

- Static paper-only guard: `PYTHONPATH=src .venv/bin/python -m pytest -q tests_v2/test_no_live_trading.py` → **2 passed**.
- No new Phase 4 code or result files were committed.
- This closure adds only documentation: this status note and the `ISSUE-009` resolution.
- Background `paper_live` and recorder process shutdown is performed separately after this note is committed.
