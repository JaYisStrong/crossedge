# CrossEdge agent rules

Read SPEC.md before any task. This is a paper-trading research project on
Polymarket 5-minute BTC Up/Down markets. Never place orders, and never request,
read, or store wallet keys, API keys, or secrets.

## Routine tasks
Downloader, parser, book replay, Parquet writer, config, scripts, and tests.
Do these directly. Write tests with the code and run them before reporting done.

## Critical tasks
Maker fill simulator, trade-direction inference, lead-lag and model statistics,
the train/holdout split, and anything that computes PnL or probabilities.

1. Write synthetic-data tests FIRST, with expected results worked out by hand.
   Stop and show me the tests before implementing.
2. Then implement against those tests. Never edit a test to make it pass. If you
   think a test is wrong, explain why and ask.
3. After implementing, list the assumptions and edge cases the tests do not
   cover, and what I should check.
4. Do not present results from these modules as findings until I have
   reviewed the logic.

## Hard rules
- No look-ahead: a feature at time t may only use data received before t.
- Holdout days (listed in config/holdout.json) stay sealed. Do not read them
  until I say Phase 3 has started.
- Fills: use the pessimistic mode for any pass/fail result. Maker rebate = 0.
- If SPEC.md is unclear or contradicts the task, ask instead of guessing.
