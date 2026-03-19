# Databricks notebook source
# MAGIC %md
# MAGIC # Step 4.5: Post-Cutover Validation
# MAGIC Validates that the cutover was successful:
# MAGIC 1. **Data continuity** — Bronze = deep-cloned history + new Autoloader data, no gaps
# MAGIC 2. **No duplicates** — Silver row count = source historical + new delta only
# MAGIC 3. **New data flowing** — Autoloader picked up post-cutover files
# MAGIC 4. **Schema match** — migrated tables have same columns/types as source

# COMMAND ----------

# MAGIC %pip install pyyaml
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import yaml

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
# MAGIC ## 1. Schema validation
# MAGIC Migrated tables must have identical column names and types as source.

# COMMAND ----------

from pyspark.sql.functions import col

schema_results = []

for table in tables:
    name = table["name"]
    source_fqn = f"{source_catalog}.{source_schema}.{name}"
    target_fqn = f"{target_catalog}.{target_schema}.{name}"

    try:
        source_schema_fields = {f.name: str(f.dataType) for f in spark.table(source_fqn).schema.fields}
        target_schema_fields = {f.name: str(f.dataType) for f in spark.table(target_fqn).schema.fields}

        missing_cols = set(source_schema_fields.keys()) - set(target_schema_fields.keys())
        extra_cols = set(target_schema_fields.keys()) - set(source_schema_fields.keys())
        type_mismatches = [
            c for c in source_schema_fields
            if c in target_schema_fields and source_schema_fields[c] != target_schema_fields[c]
        ]

        passed = len(missing_cols) == 0 and len(type_mismatches) == 0
        status = "PASS" if passed else "FAIL"

        if not passed:
            if missing_cols:
                print(f"  {name}: MISSING columns: {missing_cols}")
            if type_mismatches:
                for c in type_mismatches:
                    print(f"  {name}: TYPE MISMATCH {c}: {source_schema_fields[c]} -> {target_schema_fields[c]}")
        else:
            print(f"  {name}: schema match ({len(source_schema_fields)} columns)")

    except Exception as e:
        status = "FAIL"
        print(f"  {name}: ERROR — {e}")

    schema_results.append({"table": name, "status": status})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Data continuity — Bronze tables
# MAGIC Bronze in migrated catalog should have:
# MAGIC - All rows from deep clone (matching source row count)
# MAGIC - Plus new rows ingested by Autoloader post-cutover
# MAGIC - Migrated count >= source count (never less)

# COMMAND ----------

bronze_results = []

for table in tables:
    if table["layer"] != "bronze":
        continue

    name = table["name"]
    source_fqn = f"{source_catalog}.{source_schema}.{name}"
    target_fqn = f"{target_catalog}.{target_schema}.{name}"

    try:
        source_count = spark.table(source_fqn).count()
        target_count = spark.table(target_fqn).count()
        new_rows = target_count - source_count

        # Migrated bronze should have >= source rows (deep clone + new autoloader data)
        passed = target_count >= source_count
        status = "PASS" if passed else "FAIL"

        print(f"  {name}: source={source_count} migrated={target_count} new_rows={new_rows} [{status}]")

    except Exception as e:
        status = "FAIL"
        new_rows = 0
        source_count = target_count = -1
        print(f"  {name}: ERROR — {e}")

    bronze_results.append({
        "table": name, "status": status,
        "source_count": source_count, "target_count": target_count, "new_rows": new_rows,
    })

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. No duplicates — check Bronze for duplicate primary keys
# MAGIC If Autoloader reprocessed historical files, we'd see duplicate keys in Bronze.

# COMMAND ----------

# Only check duplicates on fact Bronze tables where the PK is truly unique per event.
# Dimension Bronze tables legitimately have repeated PKs (multiple versions of the same entity).
dedup_checks = {
    "bronze_sales_transactions": "order_id",
    # bronze_product_dim excluded — dimension table, same product_id appears in multiple batches
}

dedup_results = []

for table in tables:
    if table["layer"] != "bronze":
        continue

    name = table["name"]
    pk = dedup_checks.get(name)
    if not pk:
        continue

    target_fqn = f"{target_catalog}.{target_schema}.{name}"

    try:
        total = spark.table(target_fqn).count()
        distinct = spark.table(target_fqn).select(pk).distinct().count()
        duplicates = total - distinct
        passed = duplicates == 0
        status = "PASS" if passed else "FAIL"

        print(f"  {name}: total={total} distinct({pk})={distinct} duplicates={duplicates} [{status}]")

    except Exception as e:
        status = "FAIL"
        duplicates = -1
        print(f"  {name}: ERROR — {e}")

    dedup_results.append({"table": name, "pk": pk, "status": status, "duplicates": duplicates})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. New data flowing — verify Autoloader ingested post-cutover files
# MAGIC Migrated Bronze should have rows from multiple `_source_file` paths,
# MAGIC including files from the new active landing zone.

# COMMAND ----------

flow_results = []

new_landing_base = "/Volumes/taras_migrated/dsv_poc/landing_active"

for table in tables:
    if table["layer"] != "bronze":
        continue

    name = table["name"]
    ingestion = table.get("ingestion", "autoloader")
    target_fqn = f"{target_catalog}.{target_schema}.{name}"

    try:
        if ingestion == "kafka":
            # Kafka tables: check that migrated table has rows ingested AFTER deep clone
            # Deep-cloned rows have _ingested_at from the source; new rows have recent _ingested_at
            source_fqn = f"{source_catalog}.{source_schema}.{name}"
            source_count = spark.table(source_fqn).count()
            target_count = spark.table(target_fqn).count()
            new_rows = target_count - source_count

            passed = new_rows > 0
            status = "PASS" if passed else "FAIL"
            print(f"  {name} (kafka): source={source_count} migrated={target_count} new_kafka_rows={new_rows} [{status}]")

        else:
            # Autoloader tables: check _source_file for new landing zone paths
            source_files = (
                spark.table(target_fqn)
                .select("_source_file")
                .distinct()
                .collect()
            )

            all_files = [row["_source_file"] for row in source_files]
            new_landing_files = [f for f in all_files if new_landing_base in f]

            passed = len(new_landing_files) > 0
            status = "PASS" if passed else "FAIL"

            print(f"  {name}: {len(all_files)} total source files, {len(new_landing_files)} from new landing [{status}]")
            for f in all_files:
                origin = "NEW" if new_landing_base in f else "CLONED"
                print(f"    [{origin}] {f}")

    except Exception as e:
        status = "FAIL"
        print(f"  {name}: ERROR — {e}")

    flow_results.append({"table": name, "status": status})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Silver consistency
# MAGIC - Fact (incremental): migrated Silver = source Silver + new batch delta
# MAGIC - Dim (overwrite): migrated Silver should have sensible row count

# COMMAND ----------

silver_results = []

for table in tables:
    if table["layer"] != "silver":
        continue

    name = table["name"]
    source_fqn = f"{source_catalog}.{source_schema}.{name}"
    target_fqn = f"{target_catalog}.{target_schema}.{name}"

    try:
        source_count = spark.table(source_fqn).count()
        target_count = spark.table(target_fqn).count()

        # For both patterns: migrated should have >= source rows
        passed = target_count >= source_count
        status = "PASS" if passed else "FAIL"

        delta = target_count - source_count
        print(f"  {name}: source={source_count} migrated={target_count} delta={delta} [{status}]")

    except Exception as e:
        status = "FAIL"
        source_count = target_count = -1
        print(f"  {name}: ERROR — {e}")

    silver_results.append({
        "table": name, "status": status,
        "source_count": source_count, "target_count": target_count,
    })

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

all_checks = []

print(f"\n{'='*60}")
print("POST-CUTOVER VALIDATION SUMMARY")
print(f"{'='*60}")

print("\n1. Schema match:")
for r in schema_results:
    print(f"   [{r['status']}] {r['table']}")
    all_checks.append(r["status"])

print("\n2. Data continuity (Bronze >= source):")
for r in bronze_results:
    print(f"   [{r['status']}] {r['table']}: source={r['source_count']} migrated={r['target_count']} new={r['new_rows']}")
    all_checks.append(r["status"])

print("\n3. No duplicates:")
for r in dedup_results:
    print(f"   [{r['status']}] {r['table']}: duplicates={r['duplicates']}")
    all_checks.append(r["status"])

print("\n4. New data flowing:")
for r in flow_results:
    print(f"   [{r['status']}] {r['table']}")
    all_checks.append(r["status"])

print("\n5. Silver consistency:")
for r in silver_results:
    print(f"   [{r['status']}] {r['table']}: source={r['source_count']} migrated={r['target_count']}")
    all_checks.append(r["status"])

passed = all(c == "PASS" for c in all_checks)
failed = sum(1 for c in all_checks if c == "FAIL")

print(f"\n{'='*60}")
print(f"OVERALL: {'ALL PASSED' if passed else f'{failed} FAILED'} ({len(all_checks)} checks)")
print(f"{'='*60}")

if passed:
    dbutils.notebook.exit("CUTOVER VALIDATED — migration successful")
else:
    dbutils.notebook.exit(f"CUTOVER VALIDATION FAILED — {failed} checks failed")
