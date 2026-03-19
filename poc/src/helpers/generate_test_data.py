# Databricks notebook source
# MAGIC %md
# MAGIC # Generate Test Landing Data
# MAGIC Creates sample JSON files in the landing zone to simulate upstream data delivery.
# MAGIC Run this notebook manually to seed data before running the jobs.

# COMMAND ----------

# MAGIC %run ../config

# COMMAND ----------

import json
import random
from datetime import datetime, timedelta

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup: Create volume and schema

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# Derive volume names from the landing and checkpoint paths
# e.g. /Volumes/cat/schema/landing_active → volume name = landing_active
landing_volume = LANDING_BASE_PATH.rstrip("/").split("/")[4]
checkpoint_volume = CHECKPOINT_BASE_PATH.rstrip("/").split("/")[4]

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{landing_volume}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{checkpoint_volume}")

print(f"Schema and volumes ready: {CATALOG}.{SCHEMA}")
print(f"Landing volume: {landing_volume}, Checkpoint volume: {checkpoint_volume}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate sales transactions (Kafka event files)
# MAGIC Sales events are written as JSON files to `kafka_events/` directory.
# MAGIC The bronze Kafka ingestion notebook will produce these to the embedded Kafka broker.

# COMMAND ----------

dbutils.widgets.text("sales_batch", "1")
dbutils.widgets.text("num_sales_records", "100")

sales_batch = int(dbutils.widgets.get("sales_batch"))
num_sales_records = int(dbutils.widgets.get("num_sales_records"))

categories = ["Electronics", "Clothing", "Food", "Home", "Sports"]
base_date = datetime(2026, 1, 1) + timedelta(days=(sales_batch - 1) * 7)

sales_records = []
for i in range(num_sales_records):
    record = {
        "order_id": f"ORD-{sales_batch:03d}-{i:05d}",
        "product_id": f"PROD-{random.randint(1, 50):04d}",
        "customer_id": f"CUST-{random.randint(1, 200):05d}",
        "quantity": random.randint(1, 10),
        "unit_price": round(random.uniform(5.0, 500.0), 2),
        "order_date": (base_date + timedelta(hours=random.randint(0, 168))).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    sales_records.append(record)

# Write as JSON lines file to kafka_events directory (consumed by Kafka bronze notebook)
sales_file = f"{KAFKA_EVENTS_PATH}/sales_batch_{sales_batch:03d}.json"
dbutils.fs.put(sales_file, "\n".join(json.dumps(r) for r in sales_records), overwrite=True)
print(f"Wrote {len(sales_records)} sales events to {sales_file}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate product dimension data

# COMMAND ----------

dbutils.widgets.text("products_batch", "1")

products_batch = int(dbutils.widgets.get("products_batch"))

products = []
for i in range(1, 51):
    product = {
        "product_id": f"PROD-{i:04d}",
        "product_name": f"Product {i}",
        "category": categories[i % len(categories)],
        "unit_price": round(random.uniform(5.0, 500.0), 2),
        "updated_at": datetime.now().strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    products.append(product)

products_file = f"{LANDING_PRODUCTS_PATH}/products_batch_{products_batch:03d}.json"
dbutils.fs.put(products_file, "\n".join(json.dumps(r) for r in products), overwrite=True)
print(f"Wrote {len(products)} product records to {products_file}")
