# Databricks notebook source
# MAGIC %md
# MAGIC # Step 3: Copy Kafka Streaming Checkpoint
# MAGIC Copies the Spark Structured Streaming checkpoint for Kafka consumers
# MAGIC from the source Volume to the target Volume.
# MAGIC
# MAGIC The checkpoint stores Kafka **offsets** (topic-partition-offset tuples),
# MAGIC which are agnostic to the destination table. After deep clone + checkpoint copy,
# MAGIC the migrated streaming job resumes from where the source left off — no reprocessing.

# COMMAND ----------

# MAGIC %pip install pyyaml
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import yaml

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("inventory_path", "/Workspace/Users/taras.chaikovskyi@databricks.com/.bundle/dsv_migration_poc/dev/files/inventory/tables.yml")
dbutils.widgets.text("dry_run", "false")

inventory_path = dbutils.widgets.get("inventory_path")
dry_run = dbutils.widgets.get("dry_run").lower() == "true"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load inventory

# COMMAND ----------

with open(inventory_path, "r") as f:
    inventory = yaml.safe_load(f)

source_volume = inventory["source"]["volume"]
target_volume = inventory["target"]["volume"]
kafka_checkpoints = inventory.get("kafka_checkpoints", [])

print(f"Source volume: {source_volume}")
print(f"Target volume: {target_volume}")
print(f"Kafka checkpoints to copy: {len(kafka_checkpoints)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Copy checkpoints

# COMMAND ----------

results = []

for ckpt in kafka_checkpoints:
    name = ckpt["name"]
    source_path = f"{source_volume}/{ckpt['source_path']}"
    target_path = f"{target_volume}/{ckpt['target_path']}"

    print(f"\n{'='*60}")
    print(f"Checkpoint: {name}")
    print(f"  Source: {source_path}")
    print(f"  Target: {target_path}")

    if dry_run:
        print("  [DRY RUN] Skipped.")
        results.append({"name": name, "status": "dry_run"})
        continue

    try:
        # List source checkpoint files
        source_files = dbutils.fs.ls(source_path)
        print(f"  Source files: {len(source_files)}")

        # Copy entire checkpoint directory
        dbutils.fs.cp(source_path, target_path, recurse=True)

        # Verify
        target_files = dbutils.fs.ls(target_path)
        print(f"  Target files: {len(target_files)}")
        print(f"  OK — checkpoint copied")

        results.append({"name": name, "status": "success", "files": len(target_files)})

    except Exception as e:
        print(f"  FAILED: {e}")
        results.append({"name": name, "status": "failed", "error": str(e)})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print(f"\n{'='*60}")
print("KAFKA CHECKPOINT COPY SUMMARY")
print(f"{'='*60}")

succeeded = sum(1 for r in results if r["status"] == "success")
failed = sum(1 for r in results if r["status"] == "failed")

for r in results:
    icon = {"success": "OK", "failed": "FAIL", "dry_run": "SKIP"}[r["status"]]
    detail = f" ({r['files']} files)" if r["status"] == "success" else ""
    print(f"  [{icon}] {r['name']}{detail}")

if failed:
    dbutils.notebook.exit(f"FAILED: {failed} checkpoints failed to copy")
else:
    dbutils.notebook.exit(f"SUCCESS: {succeeded} Kafka checkpoints copied")
