# Yahoo Finance stock data with Spark and Delta Lake

Run this lab on Databricks Free Edition with three notebooks: Bronze ingests snapshots, Silver validates daily bars, and Gold builds a monthly summary. [Free Edition restricts outbound internet access](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), so download Yahoo data locally or start with the built-in synthetic sample.

## 1. Fetch daily bars locally (optional)

With Python 3.12:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install yfinance==1.9.0
python fetch_yahoo.py --out yahoo_bars.jsonl
```

The default request covers AAPL, MSFT, and NVDA over the last 90 calendar days and excludes the current New York session. For a smaller, repeatable request, pass `--start 2025-01-27 --end 2025-02-08` (end is exclusive). The exporter writes one JSONL record per ticker with the requested dates and daily bars. It uses `Close` without yfinance's automatic OHLC adjustment.

Yahoo can still throttle requests. Download once before class and replay the saved batch. Check the [yfinance usage notice](https://pypi.org/project/yfinance/) and Yahoo's terms before sharing an export.

## 2. Import and run the notebooks

[Import each `.py` file as a notebook](https://docs.databricks.com/aws/en/notebooks/notebook-export-import) and select serverless compute. In each notebook, run the first Python cell to create the widgets. Use the same Unity Catalog `catalog`, `schema`, and `prefix` in all three notebooks. Choose a schema where you can create tables, and give each student a different prefix if they share a schema.

| Run order | Notebook | What to do | Tables written |
| --- | --- | --- | --- |
| 1 | [Bronze](01_bronze.py) | For real data, [upload `yahoo_bars.jsonl` to a Unity Catalog volume](https://docs.databricks.com/aws/en/volumes/volume-files) and set `input_path` to `/Volumes/<catalog>/<schema>/<volume>/yahoo_bars.jsonl`. Leave it blank for the synthetic fixture. Run all cells and copy the printed batch ID. | `<prefix>_bronze` |
| 2 | [Silver](02_silver.py) | Set `batch_id` to the value printed by Bronze (`synthetic-v1` for the fixture). Run all cells to validate the bars, quarantine rejects, and merge valid rows. | `<prefix>_silver`, `<prefix>_quarantine` |
| 3 | [Gold](03_gold.py) | Run all cells after Silver. Gold rebuilds the monthly summary from all current Silver rows, without a batch ID. | `<prefix>_gold_monthly` |

With a fresh prefix and the synthetic fixture, expect **12 daily Silver rows**, **one quarantined negative-volume test row**, and **six monthly Gold rows** (two months for each of three tickers). Silver also attempts a direct invalid insert to show that Delta's `CHECK` rejects it. Set `inject_bad_bar` to `no` to skip both demos.

To replay, rerun Silver with the same `batch_id`, then rerun Gold. You don't need to rerun Bronze or re-upload the data. Replaying the same batch keeps the Silver key count stable; replaying an older batch can restore older values for overlapping keys. The key includes `source`, so Yahoo and synthetic series stay separate. Silver reports tickers with no accepted bars but does not check market-calendar coverage.

Gold reports observed session count, price range, total volume, and the percentage change from the first to the last available close in each month. A month can be partial, and this price change excludes dividends.

## 3. Compare file layouts (optional)

In Silver, set `run_storage_lab` to `yes` and rerun the notebook. It drops and rebuilds `<prefix>_bench_plain` and `<prefix>_bench_month` using the selected batch's accepted bars. Use a dedicated lab prefix.

Compare active file counts and bytes before and after `OPTIMIZE`, then inspect the physical plans for the same month filter on both layouts. The notebook checks that the layouts contain identical rows. The sample is large enough to demonstrate the mechanics, not to measure query speed. Automatic compaction can leave `OPTIMIZE` with nothing to merge. If your workspace does not allow `OPTIMIZE`, leave the exercise off.

References: [Delta constraints](https://docs.databricks.com/aws/en/tables/constraints) and [`OPTIMIZE`](https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize).
