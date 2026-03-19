# DSV Migration

DSV is migrating 80 data solutions from an unsecure Azure subscription to a new secure one (private endpoints). Migration scope: Databricks workspaces, Unity Catalog, Azure Storage accounts. Approach: **Single-Run** (Dual-Run ruled out — higher cost, operational complexity).

## Migration Sequence

Spokes (consumer solutions) first → Hubs (master data producers) last. Environments: Dev → Pre-Prod → Prod.

## Key Steps

- **Step 0**: Migration planning (inventory, dependencies, push/pull ingestion mapping)
- **Step 1**: Infrastructure & platform readiness (new workspace, catalog, connectivity, IaC)
- **Step 2**: Job migration as-is to new workspace (jobs still read from legacy storage)
- **Step 3**: Data migration (Delta Deep Clone, landing files copy, streaming checkpoint migration)
- **Step 4**: Cutover (switch to new storage, new catalog, repoint publishers/consumers)
- **Step 5**: Decommission legacy

## Project Structure

```
dsv-migration/
  databricks.yml                     # Blueprint DAB bundle (parameterized, deploy once)
  pyproject.toml                     # Blueprint project config
  src/
    migration/                       # Generic migration notebooks (inventory-driven)
      deep_clone_tables.py
      copy_landing_files.py
      copy_kafka_checkpoint.py
      validate_migration.py
      validate_cutover.py
  resources/
    migration_jobs.yml               # Jobs with inventory_path as runtime parameter
  manifests/                         # Solution manifest templates
    _schema.yml                      # Manifest contract definition
    _example.yml                     # Annotated example for solution teams
  poc/                               # POC-specific code (solution example)
    databricks.yml                   # POC DAB bundle (source jobs, seed, reset)
    pyproject.toml
    inventory/tables.yml             # POC inventory manifest
    resources/poc_jobs.yml           # POC-only jobs (seed data, fact sales, dim product, reset)
    src/config.py                    # Shared config for POC jobs
    src/job1_fact/                   # Fact sales ingestion (Kafka → Bronze → Silver)
    src/job2_dim/                    # Dim product ingestion (Autoloader → Bronze → Silver)
    src/helpers/                     # Test data generation, demo reset, verification
  experiments/                       # Checkpoint migration spike tests
```

The blueprint is deployed once; solutions are differentiated at runtime via the `inventory_path` parameter. See [Onboarding.md](Onboarding.md) for the solution team onboarding workflow.

## Technical Details

- All jobs use **Databricks Asset Bundles (DAB)** for CI/CD
- Orchestration: ADF/Synapse
- Streaming: Kafka and Autoloader
- Downstream consumers: Power BI, Synapse/Tabular
- Push publishers: ESB/TMS
- Pull publishers: ADF calling data extractors, SAP BW
- Checkpoint strategy:
  - Kafka: Copy checkpoint directory (tested in POC, works but not officially supported). Alternative: extract offsets to LatestOffsetTable and use startingOffsets.
  - Autoloader (pull-based/ADF-triggered): Fresh checkpoint on new landing zone — no replication needed.
  - Autoloader (push-based): May need checkpoint replication or code changes.
- Managed tables / Materialized views: Recreate via ALTER CATALOG managed location (in preview).

## Conventions

- Python/PySpark for all migration notebooks
- Databricks Asset Bundles (DAB) for deployment
- Config-driven: solution-specific parameters in manifests, not hardcoded
- All scripts are idempotent (safe to re-run)
- Blueprint is deployed once; solutions are differentiated at runtime via `inventory_path`

---

## POC Walkthrough

End-to-end demo of a single-solution migration: populate a source environment, migrate data with Delta Deep Clone, copy landing files and Kafka checkpoints, cut over to the new catalog, and validate.

### What the POC contains

| Component | Description |
|-----------|-------------|
| **Fact Sales job** | Kafka → Bronze → Silver (Structured Streaming with embedded Kafka broker) |
| **Dim Product job** | Autoloader → Bronze → Silver (file-based ingestion from a landing zone) |
| **Seed Test Data job** | Generates JSON files for Kafka replay and Autoloader ingestion |
| **Reset Demo job** | Drops catalogs, tables, storage, and volumes to start fresh |

The migration workflow is deployed from the **blueprint bundle** (repo root) and runs four tasks in parallel with a final validation gate:

```
copy_landing_files      ──┐
deep_clone_tables       ──┼──→  validate_migration
copy_kafka_checkpoint   ──┘
```

Two DAB targets in `poc/databricks.yml` point at different catalogs on the same workspace:

| Target | Catalog | Purpose |
|--------|---------|---------|
| `dev` | `taras` | Source environment |
| `dev-migrated` | `taras_migrated` | Migrated environment |

### Prerequisites

1. **Databricks CLI** installed (`databricks --version` should print ≥ 0.200)
2. **Workspace access** to the target Azure Databricks workspace
3. **ADLS access**: read/write to the storage account used for external tables
4. **Classic compute cluster**: the Fact Sales job uses an embedded Kafka broker which requires a classic cluster. The cluster ID is hardcoded in `poc/resources/poc_jobs.yml` (`existing_cluster_id`). If you use a different cluster, update that value before deploying.

### Authenticate

Set the workspace URL variable and authenticate:

```bash
WORKSPACE_HOST=https://adb-984752964297111.11.azuredatabricks.net
P=adb-984752964297111

# Authenticate (opens browser for SSO)
databricks auth login $WORKSPACE_HOST --profile=$P

# Verify — should show YES
databricks auth profiles | grep $P
```

`$P` (the profile name) and `$WORKSPACE_HOST` are used in all commands below. Update both values if you switch to a different workspace.

### Step 0 — Deploy and Reset

There are **two separate DAB bundles** to deploy:

1. **Blueprint bundle** (repo root) — contains the migration jobs (`dsv_migration_data`, `dsv_migration_cutover_validation`)
2. **POC bundle** (`poc/`) — contains the source ingestion jobs, seed data, and reset

```bash
# From the repo root: deploy the blueprint bundle
databricks bundle deploy --target dev --profile=$P

# From poc/: deploy the POC bundle
databricks bundle deploy --target dev --profile=$P
```

Reset the environment to a clean state (drops `taras_migrated` catalog, removes all source tables, deletes external storage on ADLS, clears checkpoints and landing files):

```bash
# From poc/
databricks bundle run dsv_migration_reset --target dev --profile=$P
```

### Step 1 — Populate the Source Environment

Seed initial data (batch 1 — 100 sales records, 50 products):

```bash
# From poc/
databricks bundle run dsv_poc_seed_data --target dev --profile=$P
```

Run both source ingestion jobs:

```bash
# From poc/
databricks bundle run dsv_poc_fact_sales --target dev --profile=$P
databricks bundle run dsv_poc_dim_product --target dev --profile=$P
```

**Verify:** open `poc/src/helpers/verify_data` notebook on the workspace and run the "Source table row counts" cell. Expected: bronze_sales=100, silver_sales=100, bronze_products=50, silver_products=50.

### Step 2 — Review the Migration Inventory

Open `poc/inventory/tables.yml`. It defines:

- Source/target catalog mapping (`taras` → `taras_migrated`)
- 4 tables (3 EXTERNAL with ADLS storage paths, 1 MANAGED)
- 2 landing zones (kafka_events, products)
- 1 Kafka checkpoint (kafka_sales_bronze)

MANAGED tables don't need storage paths — Unity Catalog manages their location. Kafka tables require checkpoint migration so the migrated job resumes from the correct offsets.

### Step 3 — Data Migration

Add a second batch of source data before migrating:

```bash
# From poc/
databricks bundle run dsv_poc_seed_data --target dev --profile=$P \
  --params "sales_batch=2,num_sales_records=50,products_batch=2"
databricks bundle run dsv_poc_fact_sales --target dev --profile=$P
databricks bundle run dsv_poc_dim_product --target dev --profile=$P
```

Run the migration from the **blueprint bundle**. The `inventory_path` parameter tells the migration jobs where to find the inventory file on the workspace:

```bash
# From the repo root
INVENTORY=/Workspace/Users/$(databricks current-user me --profile=$P -o json | python3 -c "import sys,json; print(json.load(sys.stdin)['userName'])")/.bundle/dsv_migration_poc/dev/files/inventory/tables.yml

databricks bundle run dsv_migration_data --target dev --profile=$P \
  --params "inventory_path=${INVENTORY},checkpoint_base=/Volumes/taras/dsv_poc/checkpoints/landing_copy,dry_run=false"
```

Expected output:
- 4 tables deep cloned (3 EXTERNAL with LOCATION + 1 MANAGED)
- 2 landing zones copied (kafka_events → landing_active, products → landing_archive)
- 1 Kafka checkpoint copied
- **VALIDATION PASSED**

> **Landing file strategy:** Kafka event files go to `landing_active` (the embedded broker replays from files). Product files go to `landing_archive` (historical files preserved for audit; the migrated Autoloader reads from `landing_active/products` with a fresh checkpoint and only picks up post-cutover files). In production with a persistent Kafka cluster, only the checkpoint needs to be copied.

### Step 4 — Cutover

Deploy the POC bundle to the migrated target. Deep Clone already created the tables; this step deploys the job definitions to run against the new catalog:

```bash
# From poc/
databricks bundle deploy --target dev-migrated --profile=$P
```

### Step 5 — Post-Cutover: Run Jobs Against the New Catalog

Seed post-cutover data (batch 4) into the new landing zone and run the migrated jobs:

```bash
# From poc/
databricks bundle run dsv_poc_seed_data --target dev-migrated --profile=$P \
  --params "sales_batch=4,num_sales_records=60,products_batch=4"

# Fact sales — the copied Kafka checkpoint ensures only batch 4 events are ingested
databricks bundle run dsv_poc_fact_sales --target dev-migrated --profile=$P \
  --params "run_date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# Dim product — fresh Autoloader checkpoint on the new landing zone
databricks bundle run dsv_poc_dim_product --target dev-migrated --profile=$P
```

**Verify:** open `poc/src/helpers/verify_data` notebook and run the "Compare source vs migrated" cell. Expected: all migrated counts ≥ source counts (deep clone + batch 4 delta).

### Step 6 — Cutover Validation

Run the post-cutover validation job from the **blueprint bundle**:

```bash
# From the repo root
databricks bundle run dsv_migration_cutover_validation --target dev --profile=$P \
  --params "inventory_path=${INVENTORY}"
```

Expected: **CUTOVER VALIDATED — migration successful**

This checks:
1. Schema match between source and target tables
2. Data continuity — Bronze ≥ source row counts (no gaps)
3. No duplicate records in Bronze
4. New data flowing — Autoloader/Kafka ingested post-cutover rows
5. Silver consistency — migrated Silver ≥ source Silver
