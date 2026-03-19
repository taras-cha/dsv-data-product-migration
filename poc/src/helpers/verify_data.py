# Databricks notebook source
# MAGIC %md
# MAGIC # Verify Data
# MAGIC Quick queries to inspect table counts, types, and compare source vs migrated.
# MAGIC Run individual cells as needed during the demo.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Source table row counts

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze_sales' AS tbl, count(*) AS cnt FROM taras.dsv_poc.bronze_sales_transactions
# MAGIC UNION ALL SELECT 'silver_sales', count(*) FROM taras.dsv_poc.silver_sales_transactions
# MAGIC UNION ALL SELECT 'bronze_products', count(*) FROM taras.dsv_poc.bronze_product_dim
# MAGIC UNION ALL SELECT 'silver_products', count(*) FROM taras.dsv_poc.silver_product_dim

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table types (EXTERNAL vs MANAGED)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_name, table_type
# MAGIC FROM taras.information_schema.tables
# MAGIC WHERE table_schema = 'dsv_poc'
# MAGIC ORDER BY table_name

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare source vs migrated

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'source' AS env, 'bronze_sales' AS tbl, count(*) AS rows FROM taras.dsv_poc.bronze_sales_transactions
# MAGIC UNION ALL SELECT 'migrated', 'bronze_sales', count(*) FROM taras_migrated.dsv_poc.bronze_sales_transactions
# MAGIC UNION ALL SELECT 'source', 'silver_sales', count(*) FROM taras.dsv_poc.silver_sales_transactions
# MAGIC UNION ALL SELECT 'migrated', 'silver_sales', count(*) FROM taras_migrated.dsv_poc.silver_sales_transactions
# MAGIC UNION ALL SELECT 'source', 'bronze_products', count(*) FROM taras.dsv_poc.bronze_product_dim
# MAGIC UNION ALL SELECT 'migrated', 'bronze_products', count(*) FROM taras_migrated.dsv_poc.bronze_product_dim
# MAGIC UNION ALL SELECT 'source', 'silver_products', count(*) FROM taras.dsv_poc.silver_product_dim
# MAGIC UNION ALL SELECT 'migrated', 'silver_products', count(*) FROM taras_migrated.dsv_poc.silver_product_dim
# MAGIC ORDER BY tbl, env
