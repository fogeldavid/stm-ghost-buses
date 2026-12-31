# Databricks notebook source
# MAGIC %md
# MAGIC # Data check
# MAGIC Fails when the newest data can't be trusted, so the job sends an email.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from ghostbuses import checks

dbutils.widgets.text("schema", "workspace.stm", "Catalog and schema for the tables")
spark.sql(f"USE {dbutils.widgets.get('schema')}")

problems = checks.find_problems(spark)
if problems:
    raise RuntimeError("Data check failed: " + "; ".join(problems))
print("No problems found")
