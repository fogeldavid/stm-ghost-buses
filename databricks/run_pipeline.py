# Databricks notebook source
# MAGIC %md
# MAGIC # STM ghost buses
# MAGIC Loads new files, cleans them and labels finished trips. AWS starts it after the daily copy.

# COMMAND ----------

# MAGIC %pip install -q gtfs-realtime-bindings==2.2.0

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from ghostbuses import pipeline, report

dbutils.widgets.text("data_path", "/Volumes/workspace/stm/data", "Folder with raw/ and static/")
dbutils.widgets.text("checkpoint_path", "/Volumes/workspace/stm/checkpoints", "Checkpoints")
dbutils.widgets.text("schema", "workspace.stm", "Catalog and schema for the tables")
dbutils.widgets.text("start_date", "", "First service date (blank = automatic)")
dbutils.widgets.text("end_date", "", "Last service date (blank = today)")
dbutils.widgets.dropdown("predictions", "no", ["yes", "no"], "Save arrival predictions")

data_path = dbutils.widgets.get("data_path").rstrip("/")
spark.sql(f"USE {dbutils.widgets.get('schema')}")
start, end = pipeline.date_range(
    dbutils.widgets.get("start_date"),
    dbutils.widgets.get("end_date"),
    pipeline.last_labelled_date(spark),
)
print(f"Service dates {start} to {end}")

# COMMAND ----------

pipeline.run_bronze(
    spark,
    f"{data_path}/raw",
    dbutils.widgets.get("checkpoint_path"),
    predictions=dbutils.widgets.get("predictions") == "yes",
)

# COMMAND ----------

pipeline.run_silver(spark, f"{data_path}/static", start, end)

# COMMAND ----------

pipeline.run_gold(spark, start, end)
display(spark.table("gold_match_rate").orderBy("feed_date"))

# COMMAND ----------

for name, table in report.build_report(
    spark.table("gold_trip_status"), spark.table("gold_match_rate")
).items():
    print(name)
    display(table)
