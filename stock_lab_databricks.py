# Databricks notebook source
# MAGIC %md
# MAGIC # Stock bars with Spark and Delta Lake
# MAGIC Import and run these three notebooks in order:
# MAGIC
# MAGIC 1. `01_bronze.py`: Ingest the Yahoo export or synthetic fixture.
# MAGIC 2. `02_silver.py`: Validate a Bronze batch and quarantine invalid bars.
# MAGIC 3. `03_gold.py`: Build the monthly summary from Silver.
# MAGIC
# MAGIC Use the same catalog, schema, and prefix in all three. Copy the batch ID from
# MAGIC Bronze into Silver. See `README.md` for setup and the optional storage exercise.
