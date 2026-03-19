# Databricks notebook source
# MAGIC %md
# MAGIC # Step 3.5: Pre-Cutover Validation
# MAGIC Validates that data migration is complete before cutover.
# MAGIC
# MAGIC **Landing files:** file count + file size match per zone (the real risk).
# MAGIC **Tables:** row count sanity check (low risk — Deep Clone guarantees consistency).
# MAGIC
# MAGIC Fails the notebook if any validation fails, blocking cutover.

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

inventory_path = dbutils.widgets.get("inventory_path")

with open(inventory_path, "r") as f:
    inventory = yaml.safe_load(f)

source_catalog = inventory["source"]["catalog"]
source_schema = inventory["source"]["schema"]
target_catalog = inventory["target"]["catalog"]
target_schema = inventory["target"]["schema"]
tables = inventory["tables"]
landing_zones = inventory.get("landing_zones", [])

print(f"Source: {source_catalog}.{source_schema}")
print(f"Target: {target_catalog}.{target_schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Landing file validation (file count + size per file)

# COMMAND ----------

landing_results = []

for zone in landing_zones:
    zone_name = zone["name"]
    source_path = zone["source_path"]
    target_path = zone["target_path"]

    print(f"\n{'='*60}")
    print(f"Landing zone: {zone_name}")

    try:
        source_files = {f.name: f.size for f in dbutils.fs.ls(source_path)}
        target_files = {f.name: f.size for f in dbutils.fs.ls(target_path)}
    except Exception as e:
        print(f"  FAIL — could not list files: {e}")
        landing_results.append({"zone": zone_name, "status": "FAIL", "error": str(e)})
        continue

    # Check file count
    missing_in_target = set(source_files.keys()) - set(target_files.keys())
    extra_in_target = set(target_files.keys()) - set(source_files.keys())

    # Check file sizes
    size_mismatches = []
    for name in source_files:
        if name in target_files and source_files[name] != target_files[name]:
            size_mismatches.append({
                "file": name,
                "source_bytes": source_files[name],
                "target_bytes": target_files[name],
            })

    passed = len(missing_in_target) == 0 and len(size_mismatches) == 0
    status = "PASS" if passed else "FAIL"

    print(f"  Source files: {len(source_files)}")
    print(f"  Target files: {len(target_files)}")
    if missing_in_target:
        print(f"  MISSING in target: {missing_in_target}")
    if extra_in_target:
        print(f"  Extra in target (not in source): {extra_in_target}")
    if size_mismatches:
        for m in size_mismatches:
            print(f"  SIZE MISMATCH: {m['file']} — source={m['source_bytes']}B, target={m['target_bytes']}B")
    if passed:
        print(f"  PASS — all {len(source_files)} files match")

    landing_results.append({
        "zone": zone_name,
        "status": status,
        "source_files": len(source_files),
        "target_files": len(target_files),
        "missing": len(missing_in_target),
        "size_mismatches": len(size_mismatches),
    })

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Table row count sanity check (Deep Clone guarantee)

# COMMAND ----------

table_results = []

for table in tables:
    table_name = table["name"]
    source_fqn = f"{source_catalog}.{source_schema}.{table_name}"
    target_fqn = f"{target_catalog}.{target_schema}.{table_name}"

    try:
        source_count = spark.table(source_fqn).count()
        target_count = spark.table(target_fqn).count()
        passed = source_count == target_count
        status = "PASS" if passed else "FAIL"
        print(f"  {table_name}: source={source_count} target={target_count} [{status}]")
    except Exception as e:
        status = "FAIL"
        source_count = target_count = -1
        print(f"  {table_name}: ERROR — {e}")

    table_results.append({
        "table": table_name,
        "status": status,
        "source_count": source_count,
        "target_count": target_count,
    })

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print(f"\n{'='*60}")
print("PRE-CUTOVER VALIDATION SUMMARY")
print(f"{'='*60}")

print("\nLanding files:")
for r in landing_results:
    icon = "PASS" if r["status"] == "PASS" else "FAIL"
    detail = f"source={r['source_files']} target={r['target_files']}"
    if r["status"] == "FAIL":
        detail += f" missing={r.get('missing',0)} size_mismatches={r.get('size_mismatches',0)}"
    print(f"  [{icon}] {r['zone']} — {detail}")

print("\nTables (row counts):")
for r in table_results:
    icon = "PASS" if r["status"] == "PASS" else "FAIL"
    print(f"  [{icon}] {r['table']} — source={r['source_count']} target={r['target_count']}")

landing_pass = all(r["status"] == "PASS" for r in landing_results)
table_pass = all(r["status"] == "PASS" for r in table_results)

print(f"\nLanding files: {'ALL PASS' if landing_pass else 'FAILED'}")
print(f"Tables: {'ALL PASS' if table_pass else 'FAILED'}")

if landing_pass and table_pass:
    dbutils.notebook.exit("VALIDATION PASSED — ready for cutover")
else:
    dbutils.notebook.exit("VALIDATION FAILED — do NOT proceed with cutover")
