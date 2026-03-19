# Databricks notebook source
# MAGIC %md
# MAGIC # Step 3: Copy Landing Files (Autoloader)
# MAGIC Uses Autoloader to incrementally discover new landing files, then copies them to the target volume.
# MAGIC
# MAGIC **Why Autoloader?** Tracks which files have been discovered via checkpoint.
# MAGIC Run multiple times — only new files since last run are copied.
# MAGIC
# MAGIC **Two-phase approach** (serverless-compatible):
# MAGIC 1. Autoloader discovers new files → writes file paths to a tracking table
# MAGIC 2. Driver-side loop reads tracking table and copies files via `dbutils.fs.cp`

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
dbutils.widgets.text("checkpoint_base", "/Volumes/taras/dsv_poc/checkpoints/landing_copy")
dbutils.widgets.text("dry_run", "false")

inventory_path = dbutils.widgets.get("inventory_path")
checkpoint_base = dbutils.widgets.get("checkpoint_base")
dry_run = dbutils.widgets.get("dry_run").lower() == "true"

print(f"Inventory: {inventory_path}")
print(f"Checkpoint base: {checkpoint_base}")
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
landing_zones = inventory.get("landing_zones", [])

print(f"Landing zones to copy: {len(landing_zones)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create target volumes

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {target_catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_catalog}.{target_schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {target_catalog}.{target_schema}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {target_catalog}.{target_schema}.landing_active")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {target_catalog}.{target_schema}.landing_archive")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {target_catalog}.{target_schema}.checkpoints")
print(f"Target volumes ready: {target_catalog}.{target_schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 1: Autoloader discovers new files → tracking table
# MAGIC
# MAGIC Autoloader reads JSON files, extracts `_metadata.file_path` and `_metadata.file_name`,
# MAGIC and writes one row per file to a tracking table. The checkpoint ensures only new files
# MAGIC are discovered on re-runs.

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, lit

TRACKING_TABLE = f"{source_catalog}.{source_schema}._landing_copy_tracker"

results = []

for zone in landing_zones:
    zone_name = zone["name"]
    source_path = zone["source_path"]
    target_path = zone["target_path"]
    checkpoint_path = f"{checkpoint_base}/{zone_name}"

    print(f"\n{'='*60}")
    print(f"Landing zone: {zone_name}")
    print(f"  Source: {source_path}")
    print(f"  Target: {target_path}")
    print(f"  Checkpoint: {checkpoint_path}")

    if dry_run:
        try:
            source_files = dbutils.fs.ls(source_path)
            print(f"  [DRY RUN] {len(source_files)} files in source")
        except Exception as e:
            print(f"  [DRY RUN] Could not list source: {e}")
        results.append({"zone": zone_name, "status": "dry_run"})
        continue

    try:
        start = time.time()

        # Autoloader discovers files — write distinct file paths to tracking table
        q = (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", f"{checkpoint_path}/_schema")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("cloudFiles.schemaEvolutionMode", "none")
            .load(source_path)
            .select(
                col("_metadata.file_path").alias("source_file_path"),
                col("_metadata.file_name").alias("file_name"),
                lit(zone_name).alias("zone"),
                lit(target_path).alias("target_dir"),
            )
            .dropDuplicates(["source_file_path"])
            .writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpoint_path)
            .option("mergeSchema", "true")
            .trigger(availableNow=True)
            .toTable(TRACKING_TABLE)
        )
        q.awaitTermination()

        # Count newly discovered files for this zone
        new_count = spark.table(TRACKING_TABLE).filter(col("zone") == zone_name).count()
        elapsed = round(time.time() - start, 1)
        print(f"  Phase 1 done in {elapsed}s — {new_count} files tracked for zone '{zone_name}'")

        results.append({
            "zone": zone_name,
            "status": "discovered",
            "elapsed_s": elapsed,
            "tracked_files": new_count,
        })

    except Exception as e:
        import traceback
        traceback.print_exc()
        results.append({"zone": zone_name, "status": "failed", "error": str(e)})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 2: Copy discovered files to target (driver-side)
# MAGIC
# MAGIC Read the tracking table and copy each file using `dbutils.fs.cp`.

# COMMAND ----------

# Build zone→target_path lookup from current inventory (not cached tracking table values)
zone_target_lookup = {z["name"]: z["target_path"] for z in landing_zones}

files_to_copy = spark.table(TRACKING_TABLE).select("source_file_path", "file_name", "zone").collect()

print(f"Total files to copy: {len(files_to_copy)}")

copied = 0
failed_files = []
start = time.time()

for row in files_to_copy:
    src = row["source_file_path"]
    target_dir = zone_target_lookup.get(row["zone"], "")
    if not target_dir:
        print(f"  SKIPPED {src}: unknown zone '{row['zone']}'")
        continue
    tgt = f"{target_dir}/{row['file_name']}"
    try:
        dbutils.fs.cp(src, tgt)
        copied += 1
    except Exception as e:
        print(f"  FAILED to copy {src}: {e}")
        failed_files.append(src)

elapsed = round(time.time() - start, 1)
print(f"Phase 2 done in {elapsed}s — {copied} files copied, {len(failed_files)} failed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print(f"\n{'='*60}")
print("LANDING FILE COPY SUMMARY (Autoloader + dbutils.fs.cp)")
print(f"{'='*60}")
print(f"Tracking table: {TRACKING_TABLE}")
print()

for r in results:
    status_icon = {"discovered": "OK", "failed": "FAIL", "dry_run": "SKIP"}[r["status"]]
    detail = ""
    if r["status"] == "discovered":
        detail = f" | {r['tracked_files']} files tracked | {r['elapsed_s']}s"
    elif r["status"] == "failed":
        detail = f" | {r.get('error', '')[:200]}"
    print(f"  [{status_icon}] {r['zone']}{detail}")

# Validate source vs target counts per zone
print()
for zone in landing_zones:
    zone_name = zone["name"]
    source_path = zone["source_path"]
    target_path = zone["target_path"]
    try:
        src_count = len(dbutils.fs.ls(source_path))
        tgt_count = len(dbutils.fs.ls(target_path))
        match = "match" if src_count == tgt_count else "MISMATCH"
        print(f"  {zone_name}: source={src_count} target={tgt_count} ({match})")
    except Exception as e:
        print(f"  {zone_name}: validation error — {e}")

print(f"\nFiles copied: {copied} | Failed: {len(failed_files)}")

if failed_files:
    dbutils.notebook.exit(f"PARTIAL: {copied} copied, {len(failed_files)} failed")
else:
    dbutils.notebook.exit(f"SUCCESS: {copied} files copied across {len(landing_zones)} zones")
