# Databricks notebook source
# MAGIC %md
# MAGIC # Reset Demo
# MAGIC Drops all tables, catalogs, checkpoints, and landing files for a clean slate.
# MAGIC Run this once before starting the demo.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drop migrated catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP CATALOG IF EXISTS taras_migrated CASCADE

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drop landing copy tracker

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS taras.dsv_poc._landing_copy_tracker

# COMMAND ----------

# MAGIC %md
# MAGIC ## Truncate external tables then drop all tables
# MAGIC TRUNCATE is needed for EXTERNAL tables because DROP only removes metadata, not the underlying data files.
# MAGIC Wrapped in try/except so this works on a clean slate where tables don't exist yet.

# COMMAND ----------

external_tables = [
    "taras.dsv_poc.bronze_sales_transactions",
    "taras.dsv_poc.silver_sales_transactions",
    "taras.dsv_poc.bronze_product_dim",
]

all_tables = external_tables + [
    "taras.dsv_poc.silver_product_dim",
]

for table in external_tables:
    try:
        spark.sql(f"TRUNCATE TABLE {table}")
        print(f"  TRUNCATED {table}")
    except Exception:
        print(f"  SKIPPED truncate {table} (does not exist)")

for table in all_tables:
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    print(f"  DROPPED {table}")

print("\nAll source tables cleaned.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean up EXTERNAL storage locations on ADLS
# MAGIC DROP TABLE only removes catalog metadata for EXTERNAL tables — the underlying ADLS
# MAGIC directories must be deleted separately to allow fresh table creation.

# COMMAND ----------

external_storage_bases = [
    "abfss://deltalake@oneenvadls.dfs.core.windows.net/taras/dsv_source",
    "abfss://deltalake@oneenvadls.dfs.core.windows.net/taras/dsv_target",
]

for base in external_storage_bases:
    try:
        dbutils.fs.rm(base, recurse=True)
        print(f"  Removed {base}")
    except Exception:
        print(f"  Skipped {base} (does not exist)")

print("\nExternal storage locations cleaned.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean up volumes (checkpoints + landing files)

# COMMAND ----------

for path in ["/Volumes/taras/dsv_poc/checkpoints", "/Volumes/taras/dsv_poc/landing"]:
    try:
        dbutils.fs.rm(path, recurse=True)
        print(f"  Removed {path}")
    except Exception:
        print(f"  Skipped {path} (does not exist)")

print("\nCheckpoints and landing files cleaned. Ready for a fresh demo run.")
