# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: ingest stock snapshots
# MAGIC Set `input_path` to a Yahoo JSONL export in a Unity Catalog volume, or leave it blank
# MAGIC for the synthetic fixture. Copy the printed batch ID into the Silver notebook.

# COMMAND ----------
import json
import re

from pyspark.sql import functions as F, types as T

for name, default in {
    "catalog": spark.sql("SELECT current_catalog()").first()[0],
    "schema": "default",
    "prefix": "stock_lab",
    "input_path": "",
}.items():
    dbutils.widgets.text(name, default)

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
bronze = f"`{catalog}`.`{schema}`.`{prefix}_bronze`"
input_path = dbutils.widgets.get("input_path").strip()

# COMMAND ----------
page_fields = ("batch_id", "source", "symbol", "bar_interval", "requested_from",
               "requested_to_exclusive", "fetched_at", "payload")
page_schema = T.StructType([T.StructField(name, T.StringType()) for name in page_fields])

if input_path:
    if not input_path.startswith("/Volumes/"):
        raise ValueError("Set input_path to a Unity Catalog /Volumes/... path.")
    pages = spark.read.schema(page_schema).option("mode", "FAILFAST").json(input_path)
    expected_source = "yahoo"
else:
    fixture = []
    for index, symbol in enumerate(("AAPL", "MSFT", "NVDA")):
        records = []
        for offset, day in enumerate(("2025-01-30", "2025-01-31", "2025-02-03", "2025-02-04")):
            p = 100 + index * 30 + offset
            records.append(dict(date=day, open=p, high=p + 2, low=p - 1,
                                close=p + 1, volume=1000 + 10 * offset))
        fixture.append(("synthetic-v1", "synthetic", symbol, "1d", "2025-01-30",
                        "2025-02-05", "2025-02-05T00:00:00+00:00", json.dumps(records)))
    pages = spark.createDataFrame(fixture, page_schema)
    expected_source = "synthetic"

invalid_page = F.lit(False)
for name in page_fields:
    invalid_page = invalid_page | F.col(name).isNull() | (F.trim(F.col(name)) == "")
invalid_page = (invalid_page | (F.col("source") != expected_source) |
                (F.col("bar_interval") != "1d") |
                ~F.col("symbol").rlike(r"^[A-Z0-9.^=_-]+$") |
                (F.col("symbol") == "__DQ_TEST__") |
                F.expr("""try_cast(requested_from AS DATE) IS NULL
                    OR try_cast(requested_to_exclusive AS DATE) IS NULL
                    OR try_cast(requested_from AS DATE) >= try_cast(requested_to_exclusive AS DATE)"""))
if pages.where(invalid_page).take(1):
    raise ValueError("Invalid snapshot metadata; use a JSONL file from the Yahoo exporter.")
batches = pages.select("batch_id").distinct().take(2)
if len(batches) != 1 or pages.groupBy("symbol").count().where("count > 1").take(1):
    raise ValueError("Upload one export: one batch ID and one snapshot per ticker.")
batch_id = batches[0]["batch_id"]

# COMMAND ----------
# MAGIC %md
# MAGIC ## Save the snapshot
# MAGIC The insert-only `MERGE` preserves the first copy of a batch. Re-uploading the same
# MAGIC export does not add duplicate snapshots.

# COMMAND ----------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {bronze} (
  batch_id STRING NOT NULL, source STRING NOT NULL, symbol STRING NOT NULL,
  bar_interval STRING NOT NULL, requested_from STRING NOT NULL,
  requested_to_exclusive STRING NOT NULL, fetched_at STRING NOT NULL, payload STRING NOT NULL
) USING DELTA
""")
pages.createOrReplaceTempView("lab_input_pages")
spark.sql(f"""
  MERGE INTO {bronze} t USING lab_input_pages s
  ON t.batch_id = s.batch_id AND t.source = s.source AND t.symbol = s.symbol
  WHEN NOT MATCHED THEN INSERT *
""")
print(f"Bronze batch ID for Silver: {batch_id}")
display(spark.table(bronze).where(F.col("batch_id") == batch_id)
        .select("source", "symbol", "requested_from", "requested_to_exclusive").orderBy("symbol"))
