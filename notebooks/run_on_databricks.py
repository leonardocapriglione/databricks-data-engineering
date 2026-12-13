# Databricks notebook source
# MAGIC %md
# MAGIC # Medallion case study on Databricks
# MAGIC Runs the same pipeline code against Unity Catalog with Delta tables.
# MAGIC Prerequisites: run `sql/00_unity_catalog_setup.sql`, add the `src/` folder to the
# MAGIC cluster (Repos / Git folder), and upload the synthetic CSVs to a Volume.

# COMMAND ----------

import sys

sys.path.append("../src")  # adjust to your Git folder layout

from medallion.io import Storage
from medallion.pipeline import run
from medallion.synthetic_data import generate

# COMMAND ----------

# Generate synthetic data locally on the driver, then copy it to a Volume (path is an example).
stats = generate("/tmp/medallion_raw")
dbutils.fs.cp("file:/tmp/medallion_raw", "/Volumes/case_study/bronze/landing/", recurse=True)
print(stats)

# COMMAND ----------

result = run(spark, "/Volumes/case_study/bronze/landing", Storage(catalog="case_study", fmt="delta"))
print(result)
