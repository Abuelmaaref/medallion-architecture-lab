# Yahoo Finance stock bars with Spark and Delta Lake

## Run live on Databricks Free Edition

Bronze downloads daily bars from Yahoo Finance on serverless notebook compute. The live run needs no API key, data upload, volume, or custom networking. It does need `yfinance` and outbound access to Yahoo. [Free Edition limits outbound access](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), and Yahoo can throttle requests.

1. [Import Bronze, Silver, and Gold as notebooks](https://docs.databricks.com/aws/en/notebooks/notebook-export-import) and select **Serverless** compute. Put [`fetch_yahoo.py`](fetch_yahoo.py) in the same workspace folder as a [Python workspace file](https://docs.databricks.com/aws/en/files/workspace-modules), not a notebook. If you opened this repo in a Databricks Git folder, the file is already there.
2. In Bronze's [Environment pane](https://docs.databricks.com/aws/en/compute/serverless/dependencies), add `yfinance==1.9.0` under **Dependencies** and click **Apply**. Silver and Gold don't need this dependency.
3. Run the first Python cell in each notebook to show its widgets. Use the same `catalog`, `schema`, and `prefix` throughout. The defaults are the active catalog and schema and the prefix `stock_lab`. Choose a Unity Catalog schema where you can create tables, and use a unique prefix if you share the schema.
4. Run the notebooks in order:

| Notebook | What to do | Managed Delta tables |
| --- | --- | --- |
| [Bronze](01_bronze.py) | Leave `source_mode` at `yahoo_live` and run all cells. Copy the printed batch ID. | `<prefix>_bronze` |
| [Silver](02_silver.py) | Paste that ID into `batch_id` and run all cells to validate the bars, quarantine rejects, and merge valid rows. | `<prefix>_silver`, `<prefix>_quarantine` |
| [Gold](03_gold.py) | Run all cells to rebuild the monthly summary from Silver. | `<prefix>_gold_monthly` |

Bronze defaults to AAPL, MSFT, and NVDA over the last 90 calendar days, excluding the current New York date. Edit `symbols` to change the comma-separated ticker list. For a fixed range, set `start` to `2025-01-27` and `end` to `2025-02-08` (exclusive). The downloader uses `Close` without yfinance's automatic OHLC adjustment.

To replay a snapshot, rerun Silver with the same `batch_id`, then rerun Gold. You don't need another Yahoo request. Silver keeps one row per source, ticker, interval, and date. Replaying an older batch can restore older values for overlapping keys. Silver reports tickers with no accepted bars but does not check market-calendar coverage. By default, it also quarantines a test row with negative volume and shows that Delta rejects a direct invalid write. Set `inject_bad_bar` to `no` to skip both demos.

Gold reports observed session count, price range, total volume, and the percentage change from the first to the last available close in each month. A month can be partial, and the price change excludes dividends.

## Load a saved Yahoo snapshot

To capture a Yahoo snapshot outside Databricks, run the commands below on your computer. [Upload `yahoo_bars.jsonl` to a Unity Catalog volume](https://docs.databricks.com/aws/en/volumes/volume-files), set `source_mode` to `yahoo_export`, and set `input_path` to `/Volumes/<catalog>/<schema>/<volume>/yahoo_bars.jsonl`. Run Bronze and copy its batch ID to Silver. Bronze won't switch to a saved export automatically if a live request fails.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install yfinance==1.9.0
python fetch_yahoo.py --out yahoo_bars.jsonl
```

Check the [yfinance usage notice](https://pypi.org/project/yfinance/) and Yahoo's terms before sharing an export.

## Compare file layouts (optional)

In Silver, set `run_storage_lab` to `yes` and rerun the notebook. It drops and rebuilds `<prefix>_bench_plain` and `<prefix>_bench_month` using the selected batch's accepted bars. Use a dedicated lab prefix.

Compare active file counts and bytes before and after `OPTIMIZE`, then inspect the physical plans for the same month filter on both layouts. The notebook checks that the layouts contain identical rows. Automatic compaction can leave `OPTIMIZE` with nothing to merge. If your workspace does not allow `OPTIMIZE`, leave the exercise off.

References: [Delta constraints](https://docs.databricks.com/aws/en/tables/constraints) and [`OPTIMIZE`](https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize).
