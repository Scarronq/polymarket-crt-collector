# Pre-registered analysis protocol (fixed before the confirmatory data is collected)

Written on 2026-12-01. Do not change after looking at confirmatory data; any later idea is **exploratory** and must be labelled so.

## Hypotheses (only these two)
- H1: `crt_long = 1` -> buy **Up** at the start of the market.
- H2: `crt_short = 1` -> buy **Down** at the start of the market.

## Data
- Confirmatory sample = only data in `polymarket-data` collected by this collector from the first workflow run onward.
- The earlier Colab data (2026-11-29..30, 172 usable markets) was already inspected and is **exploratory only**; it is not part of the confirmatory test.
- Deduplicate by `market_id`: keep the snapshot with the smallest `delay_sec`.
- Keep only: `late = 0`, `valid_book = 1` for the traded side, and a known outcome.

## Trade model (per 1 contract)
- Entry price `p` = `best_ask` of the traded side at the snapshot.
- Taker fee = `rate * p * (1 - p)`; `rate` = 0.05 for 5m/15m markets, 0.01 for others (Polymarket docs), cross-checked against `fee_rate_api` / `fee_raw` recorded by the collector. If they disagree, report both results.
- PnL = `1 - p - fee` if the market resolves in the traded direction, else `-p - fee`.

## Test
- Primary metric: mean PnL per contract after fees; report win rate, break-even win rate (mean of `p + fee`), 95% Wilson CI for win rate, and a one-sided test that mean PnL > 0.
- Two hypotheses -> significance level 0.025 each (Bonferroni).
- No conclusion before at least 300 CRT signals in total (H1 + H2) in the confirmatory sample. Below that, report only "insufficient data".
- Time-based split: the first 60% of confirmatory markets by start time are used only for descriptive checks; the last 40% (chronologically) are the final test. No parameters are tuned on the final-test part.
- Series (5m, 15m, hourly, 4h) are reported separately as **descriptive** only; the primary test pools all series.
