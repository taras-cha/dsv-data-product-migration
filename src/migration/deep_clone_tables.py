# Databricks notebook source
# MAGIC %md
# MAGIC # Step 3: Delta Deep Clone — Migrate Tables
# MAGIC Reads the table inventory and runs `CREATE OR REPLACE TABLE ... DEEP CLONE`
# MAGIC for each table from the source catalog/schema to the target catalog/schema.
# MAGIC
# MAGIC This notebook is **idempotent** — safe to re-run. Deep Clone will sync only new data on re-run.

# COMMAND ----------

# MAGIC %pip install pyyaml
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import yaml
import time

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("inventory_path", "/Workspace/Users/taras.chaikovskyi@databricks.com/.bundle/dsv_migration_poc/dev/files/inventory/tables.yml")
dbutils.widgets.text("dry_run", "false")

inventory_path = dbutils.widgets.get("inventory_path")
dry_run = dbutils.widgets.get("dry_run").lower() == "true"

print(f"Inventory: {inventory_path}")
print(f"Dry run: {dry_run}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load inventory

# COMMAND ----------

with open(inventory_path, "r") as f:
    inventory = yaml.safe_load(f)

source_catalog = inventory["source"]["catalog"]
source_schema = inventory["source"]["schema"]
target_catalog = inventory["target"]["catalog"]
target_schema = inventory["target"]["schema"]
tables = inventory["tables"]

print(f"Source: {source_catalog}.{source_schema}")
print(f"Target: {target_catalog}.{target_schema}")
print(f"Tables to clone: {len(tables)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create target catalog and schema if needed

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {target_catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_catalog}.{target_schema}")
print(f"Target catalog/schema ready: {target_catalog}.{target_schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deep Clone each table

# COMMAND ----------

results = []

for table in tables:
    table_name = table["name"]
    table_type = table.get("table_type", "MANAGED")
    source_fqn = f"{source_catalog}.{source_schema}.{table_name}"
    target_fqn = f"{target_catalog}.{target_schema}.{table_name}"

    clone_sql = f"CREATE OR REPLACE TABLE {target_fqn} DEEP CLONE {source_fqn}"

    # External tables need a LOCATION clause to place data in the target storage path
    if table_type == "EXTERNAL" and table.get("target_storage_path"):
        target_location = table["target_storage_path"]
        clone_sql += f" LOCATION '{target_location}'"

    print(f"\n{'='*60}")
    print(f"Cloning ({table_type}): {source_fqn} -> {target_fqn}")
    print(f"SQL: {clone_sql}")

    if dry_run:
        print("  [DRY RUN] Skipped.")
        results.append({"table": table_name, "status": "dry_run"})
        continue

    try:
        start = time.time()
        spark.sql(clone_sql)
        elapsed = round(time.time() - start, 1)

        # Validate row count
        target_count = spark.table(target_fqn).count()
        source_count = table.get("row_count", "unknown")

        print(f"  Done in {elapsed}s. Target rows: {target_count} (source inventory: {source_count})")
        results.append({
            "table": table_name,
            "status": "success",
            "elapsed_s": elapsed,
            "target_rows": target_count,
            "source_rows": source_count,
            "match": target_count == source_count,
        })

    except Exception as e:
        print(f"  FAILED: {type(e).__name__}: {e}")
        results.append({"table": table_name, "status": "failed", "error": str(e)})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print(f"\n{'='*60}")
print("DEEP CLONE SUMMARY")
print(f"{'='*60}")
print(f"Source: {source_catalog}.{source_schema}")
print(f"Target: {target_catalog}.{target_schema}")
print(f"")

succeeded = [r for r in results if r["status"] == "success"]
failed = [r for r in results if r["status"] == "failed"]
mismatched = [r for r in succeeded if not r.get("match", True)]

for r in results:
    status_icon = {"success": "OK", "failed": "FAIL", "dry_run": "SKIP"}[r["status"]]
    row_info = ""
    if r["status"] == "success":
        match_str = "match" if r["match"] else "MISMATCH"
        row_info = f" | rows: {r['target_rows']} ({match_str}) | {r['elapsed_s']}s"
    print(f"  [{status_icon}] {r['table']}{row_info}")

print(f"\nTotal: {len(succeeded)} succeeded, {len(failed)} failed, {len(mismatched)} row mismatches")

if failed:
    dbutils.notebook.exit(f"FAILED: {len(failed)} tables failed to clone")
elif mismatched:
    dbutils.notebook.exit(f"WARNING: {len(mismatched)} tables have row count mismatches")
else:
    dbutils.notebook.exit(f"SUCCESS: {len(succeeded)} tables cloned")
