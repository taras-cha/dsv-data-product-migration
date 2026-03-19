# Databricks notebook source
# MAGIC %md
# MAGIC # Job2 Task1: Product Dimension — Autoloader → Bronze
# MAGIC Reads JSON files from the landing zone using Autoloader and appends to the Bronze table.

# COMMAND ----------

# MAGIC %run ../config

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# COMMAND ----------

schema = StructType([
    StructField("product_id", StringType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("unit_price", DoubleType()),
    StructField("updated_at", StringType()),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Autoloader ingestion

# COMMAND ----------

df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT_PRODUCTS_BRONZE}/_schema")
    .schema(schema)
    .load(LANDING_PRODUCTS_PATH)
)

bronze_df = (
    df
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
)

writer = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PRODUCTS_BRONZE)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
)
if BRONZE_PRODUCTS_LOCATION:
    writer = writer.option("path", BRONZE_PRODUCTS_LOCATION)
query = writer.toTable(BRONZE_PRODUCTS)

query.awaitTermination()

# COMMAND ----------

count = spark.table(BRONZE_PRODUCTS).count()
print(f"Bronze products table '{BRONZE_PRODUCTS}' now has {count} rows.")
