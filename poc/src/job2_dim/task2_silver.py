# Databricks notebook source
# MAGIC %md
# MAGIC # Job2 Task2: Product Dimension — Bronze → Silver (Full Overwrite)
# MAGIC Reads the latest version of each product from Bronze and overwrites Silver completely.

# COMMAND ----------

# MAGIC %run ../config

# COMMAND ----------

from pyspark.sql.functions import col, to_timestamp, row_number
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read from Bronze — deduplicate to latest version per product

# COMMAND ----------

bronze_df = spark.table(BRONZE_PRODUCTS)

# Keep only the latest record per product_id (by _ingested_at)
window = Window.partitionBy("product_id").orderBy(col("_ingested_at").desc())

latest_df = (
    bronze_df
    .withColumn("_rank", row_number().over(window))
    .filter(col("_rank") == 1)
    .drop("_rank")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transform to Silver

# COMMAND ----------

silver_df = (
    latest_df
    .select(
        col("product_id"),
        col("product_name"),
        col("category"),
        col("unit_price"),
        to_timestamp(col("updated_at")).alias("updated_at"),
        col("_ingested_at"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Overwrite Silver

# COMMAND ----------

silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_PRODUCTS)

# COMMAND ----------

count = spark.table(SILVER_PRODUCTS).count()
print(f"Silver products table '{SILVER_PRODUCTS}' now has {count} rows.")
