# polymarket-crt-collector

Paper-data collector for Polymarket **BTC Up/Down** markets (5m / 15m / hourly / 4h).
It does **not** trade and needs **no Polymarket keys**. It only records data to test whether
CRT (Candle Range Theory) signals have any edge. Analysis rules are fixed in advance in [PROTOCOL.md](PROTOCOL.md).

## What it records
- `market_snapshots.csv` - one snapshot per market at its start: UP/DOWN best bid/ask, sizes, BTC price, CRT flags and indicators computed **only from candles closed before the market start**; `delay_sec` and `late` (late = snapshot > 90 s after start).
- `market_results.csv` - final outcome (Up/Down) of each market.
- `markets_seen.csv` - discovered markets, tokens, and fee fields returned by the API (`fee_rate_api`, `fee_raw`).
- `quotes_NNN.csv` - order-book quotes every ~4 s while markets are live (new file every 30 min).
- `collector_log.txt` - run log.

## How it runs
GitHub Actions starts a job every 5 hours (and manually). Each job collects for ~5h35m, polling every ~4 s inside the job, and every 10 minutes commits its files to the **private** repository `Scarronq/polymarket-data` under `runs/<run_id>/`. Jobs overlap by design so there is no gap; duplicates are removed at analysis time (keep the snapshot with the smallest `delay_sec` per `market_id`).

GitHub cron cannot run more often than every 5 minutes and scheduled runs can be delayed, so a long-running loop inside one job is used instead of frequent short runs.

## Setup (one time)
1. Private repo `Scarronq/polymarket-data` exists.
2. Repository secret `DATA_REPO_TOKEN`: fine-grained token limited to `polymarket-data`, permission Contents = Read and write.
3. Actions tab -> enable workflows -> run **collector** manually once with `run_minutes = 10` as a test.

## Local run
```bash
pip install -r requirements.txt
RUN_MINUTES=10 python collector.py   # writes to ./data/runs/<run_id>/
```

## Limits
- Data from GitHub-hosted runners may differ if an API blocks the runner region; the log shows `kline_source` and any HTTP errors.
- No conclusion about profitability should be drawn before the sample size in PROTOCOL.md is reached.
