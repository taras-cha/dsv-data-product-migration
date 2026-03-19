# Databricks notebook source
# MAGIC %md
# MAGIC # Autoloader Checkpoint Portability Test
# MAGIC
# MAGIC Tests whether an Autoloader checkpoint can be copied and reused with a different source path.
# MAGIC This is relevant for the DSV migration: when migrating streaming jobs from one storage account to another,
# MAGIC we need to know if we can copy the checkpoint and point it at the new storage path without reprocessing.

# COMMAND ----------

import json
import time
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Configuration
BASE_DIR = "dbfs:/tmp/autoloader_checkpoint_test"
PATH_A = f"{BASE_DIR}/source_pathA"
PATH_B = f"{BASE_DIR}/source_pathB"
CHECKPOINT_A = f"{BASE_DIR}/checkpointA"
CHECKPOINT_B = f"{BASE_DIR}/checkpointB"
TARGET_TABLE_A = f"{BASE_DIR}/target_tableA"
TARGET_TABLE_B = f"{BASE_DIR}/target_tableB"
SCHEMA_LOCATION_A = f"{BASE_DIR}/schema_A"
SCHEMA_LOCATION_B = f"{BASE_DIR}/schema_B"

print(f"Base dir: {BASE_DIR}")
print(f"Path A: {PATH_A}")
print(f"Path B: {PATH_B}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 0: Cleanup any previous run

# COMMAND ----------

dbutils.fs.rm(BASE_DIR, recurse=True)
print("Cleaned up previous test data.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create test files DIRECTLY in pathA (no subdirectories to avoid partition inference)

# COMMAND ----------

schema = StructType([
    StructField("id", IntegerType(), False),
    StructField("name", StringType(), False),
    StructField("value", IntegerType(), False),
])

# Write 5 separate JSON files directly into pathA (flat directory, no partitions)
for i in range(1, 6):
    rows = [(i * 10 + j, f"record_{i}_{j}", i * 100 + j) for j in range(1, 4)]
    df = spark.createDataFrame(rows, schema=schema)
    # Write to a temp location, then move the actual JSON file to pathA with a unique name
    tmp_path = f"{BASE_DIR}/_tmp_batch_{i}"
    df.coalesce(1).write.mode("overwrite").json(tmp_path)
    # Find the actual json file and copy it
    files = dbutils.fs.ls(tmp_path)
    for f in files:
        if f.name.startswith("part-") and f.name.endswith(".json"):
            dbutils.fs.cp(f.path, f"{PATH_A}/file_{i}.json")
            break
    dbutils.fs.rm(tmp_path, recurse=True)
    print(f"Created file_{i}.json in pathA (3 records)")

print(f"\nFiles in pathA:")
for f in dbutils.fs.ls(PATH_A):
    print(f"  {f.name} ({f.size} bytes)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Start Stream A - read from pathA with checkpointA

# COMMAND ----------

stream_a = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_LOCATION_A)
    .option("cloudFiles.partitionColumns", "")
    .schema(schema)
    .load(PATH_A)
    .writeStream
    .format("delta")
    .option("checkpointLocation", CHECKPOINT_A)
    .outputMode("append")
    .trigger(availableNow=True)
    .start(TARGET_TABLE_A)
)

stream_a.awaitTermination()
print("Stream A completed processing.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Verify Stream A results

# COMMAND ----------

df_a = spark.read.format("delta").load(TARGET_TABLE_A)
count_a = df_a.count()
print(f"Records in target table A: {count_a}")
print(f"Expected: 15 (5 files x 3 records each)")
df_a.orderBy("id").show(20, truncate=False)

assert count_a == 15, f"Expected 15 records, got {count_a}"
print("PASS: Stream A processed all 5 files correctly.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Examine key checkpoint files to understand what is path-dependent

# COMMAND ----------

def show_checkpoint_structure(checkpoint_path, label):
    """Show checkpoint structure and key file contents."""
    print(f"\n{'='*60}")
    print(f"CHECKPOINT: {label}")
    print(f"{'='*60}")

    def walk(path, indent=0):
        try:
            items = dbutils.fs.ls(path)
            for item in sorted(items, key=lambda x: x.name):
                prefix = "  " * indent
                if item.isDir():
                    print(f"{prefix}[DIR] {item.name}")
                    walk(item.path, indent + 1)
                else:
                    print(f"{prefix}{item.name} ({item.size} bytes)")
                    # Show content of key metadata files
                    if item.size < 10000 and not item.name.endswith(".crc") and not item.name.endswith(".compact"):
                        try:
                            content = dbutils.fs.head(item.path, 5000)
                            # Only print if it looks like text
                            if all(c < 128 for c in content[:100].encode('utf-8', errors='replace') if isinstance(c, int)):
                                for line in content.split('\n')[:20]:
                                    print(f"{prefix}  | {line[:200]}")
                        except:
                            pass
        except Exception as e:
            print(f"  {'  ' * indent}Error: {e}")

    walk(checkpoint_path)

show_checkpoint_structure(CHECKPOINT_A, "checkpointA (original)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Copy source files from pathA to pathB

# COMMAND ----------

def copy_recursive(src, dst):
    """Recursively copy files from src to dst using dbutils."""
    count = 0
    try:
        items = dbutils.fs.ls(src)
    except Exception as e:
        print(f"Error listing {src}: {e}")
        return 0
    for item in items:
        rel = item.name.rstrip("/")
        if item.isDir():
            count += copy_recursive(item.path, f"{dst}/{rel}")
        else:
            dbutils.fs.cp(item.path, f"{dst}/{rel}")
            count += 1
    return count

file_count = copy_recursive(PATH_A, PATH_B)
print(f"Copied {file_count} files from pathA to pathB")

print(f"\nFiles in pathB:")
for f in dbutils.fs.ls(PATH_B):
    print(f"  {f.name} ({f.size} bytes)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Copy checkpointA to checkpointB

# COMMAND ----------

ckpt_count = copy_recursive(CHECKPOINT_A, CHECKPOINT_B)
print(f"Copied {ckpt_count} checkpoint files from checkpointA to checkpointB")

show_checkpoint_structure(CHECKPOINT_B, "checkpointB (copied)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Start Stream B - read from pathB using copied checkpointB
# MAGIC
# MAGIC **Critical test**: will the copied checkpoint work with a different source path?

# COMMAND ----------

results = {}

try:
    stream_b = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", SCHEMA_LOCATION_B)
        .option("cloudFiles.partitionColumns", "")
        .schema(schema)
        .load(PATH_B)
        .writeStream
        .format("delta")
        .option("checkpointLocation", CHECKPOINT_B)
        .outputMode("append")
        .trigger(availableNow=True)
        .start(TARGET_TABLE_B)
    )

    stream_b.awaitTermination()

    # Check if there was an exception in the stream
    if stream_b.exception():
        raise stream_b.exception()

    # Check results
    try:
        df_b = spark.read.format("delta").load(TARGET_TABLE_B)
        count_b = df_b.count()
    except Exception:
        count_b = 0

    results["status"] = "SUCCESS"
    results["records_processed"] = count_b
    results["error"] = None

    print(f"Stream B completed.")
    print(f"Records in target table B: {count_b}")

    if count_b == 0:
        print("\n>>> RESULT: Checkpoint was respected - NO files were reprocessed!")
        print("The copied checkpoint prevented reprocessing of files already seen by Stream A.")
        results["behavior"] = "CHECKPOINT_RESPECTED_NO_REPROCESSING"
    elif count_b == 15:
        print("\n>>> RESULT: ALL 15 records were reprocessed despite copied checkpoint")
        print("The checkpoint did NOT transfer - Autoloader treated pathB as a new source.")
        results["behavior"] = "ALL_FILES_REPROCESSED"
    else:
        print(f"\n>>> RESULT: Partial processing - {count_b} records (unexpected)")
        results["behavior"] = f"PARTIAL_{count_b}_RECORDS"

except Exception as e:
    error_str = str(e)
    results["status"] = "ERROR"
    results["records_processed"] = 0
    results["error"] = error_str
    results["behavior"] = "STREAM_FAILED"
    print(f"\n>>> RESULT: Stream B FAILED")
    print(f"Error: {error_str[:2000]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Follow-up test - add NEW files to pathB and re-run Stream B

# COMMAND ----------

if results["status"] == "SUCCESS":
    # Add 2 more files to pathB that were never in pathA
    for i in range(6, 8):
        rows = [(i * 10 + j, f"new_record_{i}_{j}", i * 100 + j) for j in range(1, 4)]
        df_new = spark.createDataFrame(rows, schema=schema)
        tmp_path = f"{BASE_DIR}/_tmp_new_batch_{i}"
        df_new.coalesce(1).write.mode("overwrite").json(tmp_path)
        files = dbutils.fs.ls(tmp_path)
        for f in files:
            if f.name.startswith("part-") and f.name.endswith(".json"):
                dbutils.fs.cp(f.path, f"{PATH_B}/file_{i}.json")
                break
        dbutils.fs.rm(tmp_path, recurse=True)
        print(f"Created NEW file_{i}.json in pathB (3 records)")

    # Re-run Stream B
    stream_b2 = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", SCHEMA_LOCATION_B)
        .option("cloudFiles.partitionColumns", "")
        .schema(schema)
        .load(PATH_B)
        .writeStream
        .format("delta")
        .option("checkpointLocation", CHECKPOINT_B)
        .outputMode("append")
        .trigger(availableNow=True)
        .start(TARGET_TABLE_B)
    )

    stream_b2.awaitTermination()

    df_b2 = spark.read.format("delta").load(TARGET_TABLE_B)
    count_b2 = df_b2.count()
    prev = results["records_processed"]
    new_records = count_b2 - prev

    print(f"\nAfter adding 2 new files to pathB:")
    print(f"Previous count: {prev}")
    print(f"New total: {count_b2}")
    print(f"New records: {new_records}")

    if new_records == 6:
        print(">>> Incremental processing works: only new files were picked up.")
        results["incremental_test"] = "PASS"
    else:
        print(f">>> Unexpected: {new_records} new records (expected 6)")
        results["incremental_test"] = f"UNEXPECTED_{new_records}"
else:
    print("Skipping incremental test because Stream B failed.")
    results["incremental_test"] = "SKIPPED"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 70)
print("AUTOLOADER CHECKPOINT PORTABILITY TEST - FINAL RESULTS")
print("=" * 70)
print()
print(f"Stream A (pathA -> checkpointA):")
print(f"  Source: {PATH_A}")
print(f"  Records processed: 15 (5 files x 3 records)")
print(f"  Status: SUCCESS")
print()
print(f"Stream B (pathB -> COPIED checkpointB):")
print(f"  Source: {PATH_B}")
print(f"  Checkpoint: copied from checkpointA")
print(f"  Status: {results['status']}")
print(f"  Behavior: {results['behavior']}")
print(f"  Records processed: {results['records_processed']}")
if results.get('error'):
    print(f"  Error: {results['error'][:500]}")
print(f"  Incremental test: {results.get('incremental_test', 'N/A')}")
print()
print("=" * 70)

if results["behavior"] == "ALL_FILES_REPROCESSED":
    print("CONCLUSION: Autoloader checkpoint is NOT portable across source paths.")
    print("When you copy a checkpoint and point it at a different source path,")
    print("Autoloader treats it as a fresh start and reprocesses all files.")
    print()
    print("IMPLICATION FOR DSV MIGRATION:")
    print("- You CANNOT simply copy the checkpoint to avoid reprocessing.")
    print("- Strategy: Start fresh checkpoint on new landing zone.")
    print("- Ensure downstream writes are idempotent (MERGE) or accept reprocessing.")
elif results["behavior"] == "CHECKPOINT_RESPECTED_NO_REPROCESSING":
    print("CONCLUSION: Autoloader checkpoint IS portable across source paths!")
    print("The copied checkpoint prevented reprocessing.")
    print()
    print("IMPLICATION FOR DSV MIGRATION:")
    print("- You CAN copy the checkpoint when migrating to new storage.")
    print("- Autoloader will NOT reprocess files already processed from the old path.")
    if results.get("incremental_test") == "PASS":
        print("- New files on the new path ARE correctly picked up.")
elif results["behavior"] == "STREAM_FAILED":
    print("CONCLUSION: The copied checkpoint caused Stream B to FAIL.")
    print("Autoloader checkpoints contain path-specific state that prevents reuse.")
    print()
    print("IMPLICATION FOR DSV MIGRATION:")
    print("- Checkpoint copy is NOT viable for path migration.")
    print("- Must start with a fresh checkpoint on the new storage path.")

print()
print("=" * 70)

# Return the result for programmatic access
dbutils.notebook.exit(json.dumps(results))
