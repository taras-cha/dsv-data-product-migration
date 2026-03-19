# Databricks notebook source
# MAGIC %md
# MAGIC # Delta-to-Delta Streaming Checkpoint + Deep Clone Test
# MAGIC
# MAGIC **Question**: Can you copy a structured streaming checkpoint and reuse it when switching
# MAGIC from one Delta source table to a Deep Clone of that table?
# MAGIC
# MAGIC This is critical for the DSV migration: if we Deep Clone a source table to a new catalog/storage,
# MAGIC can the downstream streaming job resume from where it left off?
# MAGIC
# MAGIC ## Test Plan
# MAGIC 1. Create DeltaTable1 with 100 rows across multiple appends
# MAGIC 2. Stream from DeltaTable1 -> TargetTable1, process all data, stop
# MAGIC 3. Append 20 more rows to DeltaTable1 (unprocessed)
# MAGIC 4. Deep Clone DeltaTable1 -> DeltaTable2
# MAGIC 5. Examine checkpoint vs clone table IDs (prove they differ)
# MAGIC 6. Test fresh checkpoint + startingVersion approach
# MAGIC 7. Verify incremental processing works

# COMMAND ----------

import json
import time
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from datetime import datetime

# Explicit schema to avoid type inference mismatches
ROW_SCHEMA = StructType([
    StructField("id", IntegerType(), False),
    StructField("batch", StringType(), False),
    StructField("value", IntegerType(), False),
    StructField("created_at", TimestampType(), False),
])

# Configuration
CATALOG = "taras_dev"
SCHEMA = "delta_ckpt_test"
CHECKPOINT_BASE = "dbfs:/tmp/delta_streaming_ckpt_test"
CHECKPOINT_A = f"{CHECKPOINT_BASE}/checkpointA"
CHECKPOINT_B = f"{CHECKPOINT_BASE}/checkpointB"
CHECKPOINT_C = f"{CHECKPOINT_BASE}/checkpointC"

# Table names
TABLE1 = f"{CATALOG}.{SCHEMA}.delta_table1"
TABLE2 = f"{CATALOG}.{SCHEMA}.delta_table2"
TARGET1 = f"{CATALOG}.{SCHEMA}.target_table1"
TARGET2 = f"{CATALOG}.{SCHEMA}.target_table2"
TARGET3 = f"{CATALOG}.{SCHEMA}.target_table3"

results = {}
print("Configuration:")
print(f"  Catalog: {CATALOG}")
print(f"  Schema: {SCHEMA}")
print(f"  Checkpoint base: {CHECKPOINT_BASE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 0: Cleanup previous runs

# COMMAND ----------

spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCHEMA} CASCADE")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"  Schema {CATALOG}.{SCHEMA} ready")

dbutils.fs.rm(CHECKPOINT_BASE, recurse=True)
print(f"  Cleaned checkpoint directories")
print("\nCleanup complete.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create DeltaTable1 with initial data (100 rows across 5 appends)

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE {TABLE1} (
        id INT,
        batch STRING,
        value INT,
        created_at TIMESTAMP
    ) USING DELTA
""")

for batch_num in range(1, 6):
    rows = [
        (batch_num * 100 + i, f"batch_{batch_num}", batch_num * 1000 + i, datetime.now())
        for i in range(1, 21)
    ]
    df = spark.createDataFrame(rows, ROW_SCHEMA)
    df.write.format("delta").mode("append").saveAsTable(TABLE1)
    print(f"  Batch {batch_num}: appended 20 rows (ids {batch_num*100+1}-{batch_num*100+20})")

total = spark.sql(f"SELECT COUNT(*) as cnt FROM {TABLE1}").collect()[0].cnt
print(f"\nTotal rows in DeltaTable1: {total}")
assert total == 100, f"Expected 100, got {total}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Show DeltaTable1 history

# COMMAND ----------

print("DeltaTable1 DESCRIBE HISTORY:")
history1 = spark.sql(f"DESCRIBE HISTORY {TABLE1}")
history1.select("version", "timestamp", "operation", "operationParameters").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Stream all 100 rows from DeltaTable1 -> TargetTable1

# COMMAND ----------

stream1 = (
    spark.readStream
    .format("delta")
    .table(TABLE1)
    .writeStream
    .format("delta")
    .option("checkpointLocation", CHECKPOINT_A)
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(TARGET1)
)

stream1.awaitTermination()
print("Stream1 completed processing.")

count_target1 = spark.sql(f"SELECT COUNT(*) as cnt FROM {TARGET1}").collect()[0].cnt
print(f"Rows in TargetTable1: {count_target1}")
assert count_target1 == 100, f"Expected 100, got {count_target1}"
print("PASS: Stream1 processed all 100 rows.")
results["stream1_count"] = count_target1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Examine checkpointA offset files (the reservoirId is stored here)

# COMMAND ----------

def show_checkpoint_details(checkpoint_path, label):
    """Show checkpoint structure and critical offset content."""
    print(f"\n{'='*70}")
    print(f"CHECKPOINT: {label}")
    print(f"Path: {checkpoint_path}")
    print(f"{'='*70}")

    def walk_and_show(path, indent=0):
        try:
            items = dbutils.fs.ls(path)
            for item in sorted(items, key=lambda x: x.name):
                prefix = "  " * indent
                if item.isDir():
                    print(f"{prefix}[DIR] {item.name}")
                    walk_and_show(item.path, indent + 1)
                else:
                    print(f"{prefix}{item.name} ({item.size} bytes)")
                    if item.size < 10000 and not item.name.endswith(".crc"):
                        try:
                            content = dbutils.fs.head(item.path, 5000)
                            for line in content.strip().split('\n')[:30]:
                                print(f"{prefix}  | {line[:300]}")
                        except:
                            print(f"{prefix}  | (binary or unreadable)")
        except Exception as e:
            print(f"{'  ' * indent}Error listing {path}: {e}")

    walk_and_show(checkpoint_path)

show_checkpoint_details(CHECKPOINT_A, "checkpointA (after processing 100 rows)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Extract reservoirId from checkpoint offset files

# COMMAND ----------

print("Examining checkpointA offset files for reservoirId:")
checkpoint_reservoir_id = None
checkpoint_reservoir_version = None

try:
    offsets_path = f"{CHECKPOINT_A}/offsets"
    for f in dbutils.fs.ls(offsets_path):
        if not f.name.endswith(".crc"):
            content = dbutils.fs.head(f.path, 2000)
            print(f"\n--- offset file: {f.name} ---")
            print(content)
            try:
                lines = content.strip().split('\n')
                for line in lines:
                    if "reservoirId" in line:
                        offset_data = json.loads(line)
                        checkpoint_reservoir_id = offset_data.get("reservoirId", "not found")
                        checkpoint_reservoir_version = offset_data.get("reservoirVersion", "not found")
                        print(f"\n  >>> reservoirId in checkpoint: {checkpoint_reservoir_id}")
                        print(f"  >>> reservoirVersion in checkpoint: {checkpoint_reservoir_version}")
            except Exception as parse_err:
                print(f"  Parse error: {parse_err}")
except Exception as e:
    print(f"Error reading offsets: {e}")

results["checkpoint_reservoir_id"] = str(checkpoint_reservoir_id)
results["checkpoint_reservoir_version"] = str(checkpoint_reservoir_version)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Append 20 more rows to DeltaTable1 (DO NOT process with Stream1)

# COMMAND ----------

new_rows = [
    (600 + i, "batch_6_unprocessed", 6000 + i, datetime.now())
    for i in range(1, 21)
]
df_new = spark.createDataFrame(new_rows, ROW_SCHEMA)
df_new.write.format("delta").mode("append").saveAsTable(TABLE1)

total_after = spark.sql(f"SELECT COUNT(*) as cnt FROM {TABLE1}").collect()[0].cnt
print(f"DeltaTable1 now has {total_after} rows (100 original + 20 new)")
print("These 20 new rows have NOT been processed by Stream1.")

print("\nDeltaTable1 DESCRIBE HISTORY (after new append):")
spark.sql(f"DESCRIBE HISTORY {TABLE1}").select("version", "timestamp", "operation").show(truncate=False)

results["table1_final_count"] = total_after

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Deep Clone DeltaTable1 -> DeltaTable2

# COMMAND ----------

print("Starting Deep Clone...")
start_time = time.time()
spark.sql(f"CREATE TABLE {TABLE2} DEEP CLONE {TABLE1}")
clone_time = time.time() - start_time
print(f"Deep Clone completed in {clone_time:.1f} seconds")

count_table2 = spark.sql(f"SELECT COUNT(*) as cnt FROM {TABLE2}").collect()[0].cnt
print(f"DeltaTable2 row count: {count_table2}")
assert count_table2 == 120, f"Expected 120, got {count_table2}"

print("\nDeltaTable2 DESCRIBE HISTORY (the clone):")
history2 = spark.sql(f"DESCRIBE HISTORY {TABLE2}")
history2.select("version", "timestamp", "operation", "operationParameters").show(truncate=False)

results["table2_count"] = count_table2

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Compare table IDs - THIS IS THE KEY FINDING

# COMMAND ----------

detail1 = spark.sql(f"DESCRIBE DETAIL {TABLE1}").collect()[0]
detail2 = spark.sql(f"DESCRIBE DETAIL {TABLE2}").collect()[0]

print(f"{'='*70}")
print("TABLE ID COMPARISON (critical for checkpoint portability)")
print(f"{'='*70}")
print(f"DeltaTable1 ID:               {detail1['id']}")
print(f"DeltaTable2 (clone) ID:       {detail2['id']}")
print(f"Checkpoint reservoirId:       {checkpoint_reservoir_id}")
print(f"")
print(f"DeltaTable1 ID matches checkpoint? {detail1['id'] == checkpoint_reservoir_id}")
print(f"DeltaTable2 ID matches checkpoint? {detail2['id'] == checkpoint_reservoir_id}")
print(f"Tables have same ID?              {detail1['id'] == detail2['id']}")
print(f"")
print(f"DeltaTable1 location: {detail1['location']}")
print(f"DeltaTable2 location: {detail2['location']}")

results["table1_id"] = detail1['id']
results["table2_id"] = detail2['id']
results["ids_match"] = detail1['id'] == detail2['id']
results["checkpoint_matches_table1"] = detail1['id'] == checkpoint_reservoir_id
results["checkpoint_matches_table2"] = detail2['id'] == checkpoint_reservoir_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## TEST 1 RESULT: Checkpoint Copy Analysis
# MAGIC
# MAGIC We already confirmed in a prior run that copying the checkpoint and pointing at DeltaTable2
# MAGIC fails with: `DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE`
# MAGIC
# MAGIC The checkpoint stores `reservoirId` = DeltaTable1's UUID. Deep Clone creates a new table
# MAGIC with a different UUID. Structured streaming validates the ID and rejects the checkpoint.

# COMMAND ----------

print("="*70)
print("TEST 1 RESULT: Copied checkpoint + Deep Clone source")
print("="*70)
print()

if not results["ids_match"]:
    print("CONFIRMED: Deep Clone creates a NEW table ID.")
    print(f"  Original table ID:  {results['table1_id']}")
    print(f"  Cloned table ID:    {results['table2_id']}")
    print(f"  Checkpoint expects: {checkpoint_reservoir_id}")
    print()
    print("When a copied checkpoint is used with the cloned table, Spark throws:")
    print("  DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE")
    print("  'The streaming query was reading from an unexpected Delta table'")
    print()
    print(">>> TEST 1 VERDICT: CHECKPOINT COPY DOES NOT WORK WITH DEEP CLONE")
    results["test1_result"] = "FAIL_DIFFERENT_TABLE_ID"
else:
    print("UNEXPECTED: Table IDs match! Checkpoint copy might work.")
    results["test1_result"] = "IDS_MATCH_UNEXPECTEDLY"

# COMMAND ----------

# MAGIC %md
# MAGIC ## TEST 2: Fresh checkpoint with startingVersion
# MAGIC
# MAGIC ### Step 9: Determine the right startingVersion

# COMMAND ----------

print("DeltaTable2 history:")
h2 = spark.sql(f"DESCRIBE HISTORY {TABLE2}")
h2.select("version", "timestamp", "operation", "operationParameters").show(truncate=False)

# Clone creates everything at version 0. startingVersion=1 skips all cloned data.
clone_version = 0
starting_version = clone_version + 1
print(f"Clone is at version: {clone_version}")
print(f"Will use startingVersion: {starting_version}")
print("Only data appended AFTER the clone will be processed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 10: Append 10 new rows to DeltaTable2 (post-clone data)

# COMMAND ----------

post_clone_rows = [
    (700 + i, "batch_7_post_clone", 7000 + i, datetime.now())
    for i in range(1, 11)
]
df_post = spark.createDataFrame(post_clone_rows, ROW_SCHEMA)
df_post.write.format("delta").mode("append").saveAsTable(TABLE2)

count_table2_after = spark.sql(f"SELECT COUNT(*) as cnt FROM {TABLE2}").collect()[0].cnt
print(f"DeltaTable2 now has {count_table2_after} rows (120 cloned + 10 new)")

print("\nDeltaTable2 history after new append:")
spark.sql(f"DESCRIBE HISTORY {TABLE2}").select("version", "timestamp", "operation").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 11: Start Stream with fresh checkpoint + startingVersion

# COMMAND ----------

print("="*70)
print("TEST 2: Fresh checkpoint + startingVersion")
print("="*70)
print(f"Reading from: {TABLE2}")
print(f"Using checkpoint: {CHECKPOINT_C} (fresh)")
print(f"startingVersion: {starting_version}")
print(f"Writing to: {TARGET3}")
print()

stream3 = (
    spark.readStream
    .format("delta")
    .option("startingVersion", starting_version)
    .table(TABLE2)
    .writeStream
    .format("delta")
    .option("checkpointLocation", CHECKPOINT_C)
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(TARGET3)
)

stream3.awaitTermination()

exc = stream3.exception()
if exc:
    print(f"Stream3 FAILED: {exc}")
    results["test2_result"] = "ERROR"
    results["test2_error"] = str(exc)[:2000]
    results["test2_target3_count"] = 0
else:
    count_target3 = spark.sql(f"SELECT COUNT(*) as cnt FROM {TARGET3}").collect()[0].cnt
    print(f"Stream3 completed successfully!")
    print(f"Rows in TargetTable3: {count_target3}")

    if count_target3 == 10:
        results["test2_result"] = "PASS"
        print(f"\n>>> PERFECT - Only 10 post-clone rows picked up")
    elif count_target3 == 130:
        results["test2_result"] = "FULL_REPROCESS"
        print(f"\n>>> All 130 rows processed (full reprocess)")
    else:
        results["test2_result"] = f"UNEXPECTED_{count_target3}"
        print(f"\n>>> Unexpected: {count_target3} rows")

    results["test2_error"] = None
    results["test2_target3_count"] = count_target3

    print(f"\nData in TargetTable3 by batch:")
    spark.sql(f"""
        SELECT batch, COUNT(*) as cnt, MIN(id) as min_id, MAX(id) as max_id
        FROM {TARGET3} GROUP BY batch ORDER BY batch
    """).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 12: Verify incremental processing works

# COMMAND ----------

if results.get("test2_result") == "PASS":
    # Add 5 more rows
    extra_rows = [
        (800 + i, "batch_8_incremental", 8000 + i, datetime.now())
        for i in range(1, 6)
    ]
    df_extra = spark.createDataFrame(extra_rows, ROW_SCHEMA)
    df_extra.write.format("delta").mode("append").saveAsTable(TABLE2)
    print("Added 5 more rows to DeltaTable2")

    stream3b = (
        spark.readStream
        .format("delta")
        .option("startingVersion", starting_version)
        .table(TABLE2)
        .writeStream
        .format("delta")
        .option("checkpointLocation", CHECKPOINT_C)
        .outputMode("append")
        .trigger(availableNow=True)
        .toTable(TARGET3)
    )
    stream3b.awaitTermination()

    count_target3_after = spark.sql(f"SELECT COUNT(*) as cnt FROM {TARGET3}").collect()[0].cnt
    new_rows_count = count_target3_after - results["test2_target3_count"]
    print(f"TargetTable3 count after incremental: {count_target3_after}")
    print(f"New rows picked up: {new_rows_count}")

    if new_rows_count == 5:
        print(">>> PASS: Incremental processing works correctly")
        results["test2_incremental"] = "PASS"
    else:
        print(f">>> Unexpected: {new_rows_count} new rows (expected 5)")
        results["test2_incremental"] = f"UNEXPECTED_{new_rows_count}"
else:
    print("Skipping incremental test (Test 2 did not pass).")
    results["test2_incremental"] = "SKIPPED"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Final Summary

# COMMAND ----------

print("=" * 70)
print("DELTA STREAMING CHECKPOINT + DEEP CLONE TEST - FINAL RESULTS")
print("=" * 70)
print()

print("SETUP:")
print(f"  DeltaTable1: {TABLE1}")
print(f"    - 100 initial rows (5 batches x 20 rows)")
print(f"    - 20 additional unprocessed rows (batch 6)")
print(f"    - Table ID: {results.get('table1_id', 'N/A')}")
print(f"  DeltaTable2 (Deep Clone): {TABLE2}")
print(f"    - 120 rows from clone + 10 post-clone rows")
print(f"    - Table ID: {results.get('table2_id', 'N/A')}")
print(f"    - IDs match original: {results.get('ids_match', 'N/A')}")
print()

print("CHECKPOINT ANALYSIS:")
print(f"  reservoirId stored in checkpoint: {results.get('checkpoint_reservoir_id', 'N/A')}")
print(f"  reservoirVersion in checkpoint:   {results.get('checkpoint_reservoir_version', 'N/A')}")
print(f"  Checkpoint matches DeltaTable1:   {results.get('checkpoint_matches_table1', 'N/A')}")
print(f"  Checkpoint matches DeltaTable2:   {results.get('checkpoint_matches_table2', 'N/A')}")
print()

print("TEST 1: Copied checkpoint + Deep Clone source")
print(f"  Result: {results.get('test1_result', 'N/A')}")
if results.get('test1_result') == 'FAIL_DIFFERENT_TABLE_ID':
    print("  Explanation: Deep Clone creates a new table UUID. The checkpoint stores the")
    print("  original table's UUID. Spark validates this and throws")
    print("  DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE.")
print()

print("TEST 2: Fresh checkpoint + startingVersion")
print(f"  startingVersion used: {starting_version}")
print(f"  Result: {results.get('test2_result', 'N/A')}")
print(f"  Rows in TargetTable3: {results.get('test2_target3_count', 'N/A')}")
print(f"  Incremental test: {results.get('test2_incremental', 'N/A')}")
print()

print("=" * 70)
print("CONCLUSIONS & MIGRATION IMPLICATIONS")
print("=" * 70)

test1 = results.get('test1_result', '')
test2 = results.get('test2_result', '')

print()
print("1. CHECKPOINT COPY + DEEP CLONE: DOES NOT WORK")
print("   - Deep Clone creates a new table with a different UUID")
print("   - Streaming checkpoint contains the original table's reservoirId")
print("   - Spark rejects the checkpoint when reading from the cloned table")
print()

if test2 == "PASS":
    print("2. FRESH CHECKPOINT + startingVersion: WORKS")
    print("   - Use startingVersion = 1 (first version after clone's version 0)")
    print("   - Only data appended AFTER the clone is processed")
    if results.get("test2_incremental") == "PASS":
        print("   - Subsequent incremental processing works correctly")
    print()
    print("RECOMMENDED MIGRATION STRATEGY FOR DELTA-TO-DELTA STREAMING:")
    print("   a) Process ALL pending data with the old stream BEFORE cloning")
    print("   b) Deep Clone the source table to the new location")
    print("   c) Start the new stream with a FRESH checkpoint + startingVersion=1")
    print("   d) Only data written to the clone after the clone operation will be processed")
    print()
    print("   IMPORTANT: If there is unprocessed data in the original table at clone time,")
    print("   those rows exist in the clone at version 0 and will be SKIPPED by startingVersion=1.")
    print("   Solution: drain all pending data before cloning, or use startingVersion=0 to")
    print("   reprocess everything (requires idempotent writes downstream).")
else:
    print(f"2. FRESH CHECKPOINT + startingVersion: {test2}")

print()
print("=" * 70)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup

# COMMAND ----------

# Clean up all test artifacts
for t in [TABLE1, TABLE2, TARGET1, TARGET2, TARGET3]:
    spark.sql(f"DROP TABLE IF EXISTS {t}")
    print(f"  Dropped {t}")
spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{SCHEMA} CASCADE")
dbutils.fs.rm(CHECKPOINT_BASE, recurse=True)
print("\nCleanup complete - all test tables and checkpoints removed.")

# COMMAND ----------

dbutils.notebook.exit(json.dumps(results, default=str))
