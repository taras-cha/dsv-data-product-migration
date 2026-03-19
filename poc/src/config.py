# Databricks notebook source
# MAGIC %md
# MAGIC # Shared Configuration
# MAGIC Run this notebook via `%run ../config` to load shared settings.

# COMMAND ----------

# Widgets for parameters passed from job definitions
dbutils.widgets.text("catalog", "taras")
dbutils.widgets.text("schema", "dsv_poc")
dbutils.widgets.text("landing_base_path", "/Volumes/taras/dsv_poc/landing")
dbutils.widgets.text("checkpoint_base_path", "/Volumes/taras/dsv_poc/checkpoints")
dbutils.widgets.text("external_storage_base", "")

# Read parameters
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
LANDING_BASE_PATH = dbutils.widgets.get("landing_base_path")
CHECKPOINT_BASE_PATH = dbutils.widgets.get("checkpoint_base_path")
EXTERNAL_STORAGE_BASE = dbutils.widgets.get("external_storage_base").strip()

# Derived paths — landing and checkpoints
LANDING_SALES_PATH = f"{LANDING_BASE_PATH}/sales"
LANDING_PRODUCTS_PATH = f"{LANDING_BASE_PATH}/products"
KAFKA_EVENTS_PATH = f"{LANDING_BASE_PATH}/kafka_events"
CHECKPOINT_SALES_BRONZE = f"{CHECKPOINT_BASE_PATH}/kafka_sales_bronze"
CHECKPOINT_PRODUCTS_BRONZE = f"{CHECKPOINT_BASE_PATH}/products_bronze"

# EXTERNAL table storage locations (empty = MANAGED, Spark picks the location)
BRONZE_SALES_LOCATION = f"{EXTERNAL_STORAGE_BASE}/bronze_sales_transactions" if EXTERNAL_STORAGE_BASE else None
SILVER_SALES_LOCATION = f"{EXTERNAL_STORAGE_BASE}/silver_sales_transactions" if EXTERNAL_STORAGE_BASE else None
BRONZE_PRODUCTS_LOCATION = f"{EXTERNAL_STORAGE_BASE}/bronze_product_dim" if EXTERNAL_STORAGE_BASE else None

# Kafka config (embedded broker on classic cluster)
KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "sales-events"

# Table names
BRONZE_SALES = f"{CATALOG}.{SCHEMA}.bronze_sales_transactions"
SILVER_SALES = f"{CATALOG}.{SCHEMA}.silver_sales_transactions"
BRONZE_PRODUCTS = f"{CATALOG}.{SCHEMA}.bronze_product_dim"
SILVER_PRODUCTS = f"{CATALOG}.{SCHEMA}.silver_product_dim"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

print(f"Catalog: {CATALOG}")
print(f"Schema: {SCHEMA}")
print(f"Landing base: {LANDING_BASE_PATH}")
print(f"Checkpoint base: {CHECKPOINT_BASE_PATH}")
print(f"External storage: {EXTERNAL_STORAGE_BASE or '(managed)'}") 
print(f"Kafka: {KAFKA_BROKER} / {KAFKA_TOPIC}")
