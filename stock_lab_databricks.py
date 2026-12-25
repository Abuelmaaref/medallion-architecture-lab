# Databricks notebook source
# MAGIC %md
# MAGIC # Yahoo Finance stock bars with Spark and Delta Lake
# MAGIC On Databricks Free Edition, select serverless compute and run these notebooks in order:
# MAGIC
# MAGIC 1. `01_bronze.py`: Add `yfinance==1.9.0` to the notebook environment, keep `fetch_yahoo.py`
# MAGIC    alongside Bronze as a Python workspace file, and run with `source_mode=yahoo_live`.
# MAGIC 2. `02_silver.py`: Paste Bronze's printed batch ID into `batch_id` and run Silver.
# MAGIC 3. `03_gold.py`: Build the monthly summary from Silver.
# MAGIC
# MAGIC Use the same catalog, schema, and prefix throughout. See `README.md` for setup,
# MAGIC how to load a saved Yahoo snapshot, and the optional storage exercise.
