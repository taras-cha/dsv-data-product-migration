# Solution Team Onboarding Workflow

## Overview

Each data solution team migrates by providing a single `tables.yml` manifest. The platform team handles everything else: code, deployment, execution, and validation.

## Onboarding Flow

```mermaid
sequenceDiagram
    participant ST as Solution Team
    participant PR as Platform Repo
    participant PT as Platform Team
    participant WS as Databricks Workspace

    ST->>PR: Submit PR with tables.yml
    PT->>PR: Review and merge
    PT->>WS: Upload manifest to UC Volume
    PT->>WS: Run Step 3 (data migration)
    WS-->>PT: Validation results
    PT->>ST: Notify: "data migrated, ready for cutover"
    ST->>ST: Test jobs against new catalog (dev-migrated)
    PT->>WS: Run Step 4 (cutover)
    PT->>WS: Run Step 5 (post-cutover validation)
    WS-->>PT: All checks pass
    PT->>ST: Migration complete
```

## Step-by-Step for Solution Teams

### 1. Create your `tables.yml`

Copy `manifests/_example.yml` and fill in your solution's details. The manifest defines:

- **Solution metadata**: name, owner team, priority, spoke/hub type
- **Source/target catalogs**: where your data lives today and where it's going
- **Tables**: every table to deep clone, with type (EXTERNAL/MANAGED) and storage paths
- **Landing zones** (if applicable): file-based ingestion paths for Autoloader copy
- **Kafka checkpoints** (if applicable): streaming checkpoint directories to replicate

### 2. Submit a PR to the platform repo

Add your manifest to `manifests/<solution_name>/tables.yml`. The platform team reviews for:

- Schema compliance (all required fields present)
- Target catalog/storage paths follow naming conventions
- No conflicts with other solutions' target paths
- Infrastructure readiness (target storage account, networking)

### 3. Platform runs data migration (Step 3)

Once merged, the platform team:

```bash
databricks jobs run-now <MIGRATION_JOB_ID> \
  --json '{"job_parameters": {"inventory_path": "/Volumes/platform/migration/manifests/<solution_name>/tables.yml", "checkpoint_base": "/Volumes/<target_catalog>/<target_schema>/checkpoints/landing_copy"}}'
```

This triggers three parallel tasks + validation:
- Deep Clone all tables from source to target catalog
- Copy landing files to target volumes
- Copy Kafka checkpoints (if any)
- Pre-cutover validation (row counts, file counts)

### 4. Solution team verifies

After Step 3 completes, the solution team:

- Deploys their jobs to the new workspace/catalog (`databricks bundle deploy --target dev-migrated`)
- Runs jobs end-to-end against the migrated data
- Confirms Bronze/Silver tables are correct
- Confirms streaming picks up from the right offset

### 5. Platform runs cutover (Step 4)

Once the solution team signs off:

```bash
databricks jobs run-now <CUTOVER_VALIDATION_JOB_ID> \
  --json '{"job_parameters": {"inventory_path": "/Volumes/platform/migration/manifests/<solution_name>/tables.yml"}}'
```

Post-cutover validation checks:
- Schema match between source and target
- Bronze continuity (migrated >= source row counts)
- No duplicate records
- New data flowing (Kafka / Autoloader producing new rows)
- Silver consistency

### 6. Decommission legacy

After validation passes:
- Solution team switches all downstream consumers (Power BI, Synapse) to the new catalog
- Platform team schedules legacy workspace/storage decommission

## Manifest Example

```yaml
solution_name: sales_analytics
owner_team: sales-data-engineering@dsv.com
priority: 10
solution_type: spoke

source:
  catalog: sales_analytics_legacy
  schema: main
  volume: /Volumes/sales_analytics_legacy/main

target:
  catalog: sales_analytics
  schema: main
  volume: /Volumes/sales_analytics/main

tables:
  - name: bronze_orders
    table_type: EXTERNAL
    format: DELTA
    layer: bronze
    ingestion: kafka
    clone_strategy: deep_clone
    storage_path: abfss://deltalake@legacy.dfs.core.windows.net/sales/bronze_orders
    target_storage_path: abfss://deltalake@secure.dfs.core.windows.net/sales/bronze_orders

  - name: silver_orders
    table_type: EXTERNAL
    format: DELTA
    layer: silver
    clone_strategy: deep_clone
    storage_path: abfss://deltalake@legacy.dfs.core.windows.net/sales/silver_orders
    target_storage_path: abfss://deltalake@secure.dfs.core.windows.net/sales/silver_orders

  - name: silver_order_summary
    table_type: MANAGED
    format: DELTA
    layer: silver
    clone_strategy: deep_clone

landing_zones:
  - name: order_events
    source_path: /Volumes/sales_analytics_legacy/main/landing/order_events
    target_path: /Volumes/sales_analytics/main/landing_active/order_events

kafka_checkpoints:
  - name: orders_bronze_checkpoint
    source_path: checkpoints/orders_bronze
    target_path: checkpoints/orders_bronze
```

## FAQ

**Q: What if my solution has no Kafka or landing files?**
A: Leave `landing_zones` and `kafka_checkpoints` empty or omit them. Only `tables` is required.

**Q: What about MANAGED tables?**
A: Deep Clone handles them automatically. No `storage_path` or `target_storage_path` needed — the catalog manages the location.

**Q: Can I add tables after the initial migration?**
A: Yes. Update your `tables.yml` and submit a new PR. The migration scripts are idempotent — re-running will clone only the new/changed tables.

**Q: What's the `priority` field?**
A: Controls migration order across all 80 solutions. Lower number = migrated earlier. Spokes (consumers) go before hubs (producers) to minimize downtime.

**Q: My solution has dependencies on a hub. What happens?**
A: Spokes are migrated first while still reading from legacy hub storage. Once your spoke is migrated and validated, the hub migrates last. During the gap, your spoke's jobs in the new workspace still read from the legacy hub via cross-catalog access.
