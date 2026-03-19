# Databricks notebook source
# MAGIC %md
# MAGIC # Job1 Task2: Sales Transactions — Bronze → Silver (Incremental Batch)
# MAGIC Reads new rows from Bronze using `_ingested_at >= run_date` and appends to Silver.
# MAGIC If `run_date` is empty, processes all unprocessed data (full load).

# COMMAND ----------

# MAGIC %run ../config

# COMMAND ----------

from pyspark.sql.functions import col, to_timestamp, current_timestamp, round as spark_round

# COMMAND ----------

dbutils.widgets.text("run_date", "")
run_date = dbutils.widgets.get("run_date")

print(f"run_date parameter: '{run_date}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read from Bronze (incremental by run_date)

# COMMAND ----------

bronze_df = spark.table(BRONZE_SALES)

if run_date:
    bronze_df = bronze_df.filter(col("_ingested_at") >= run_date)
    print(f"Filtering Bronze rows where _ingested_at >= '{run_date}'")
else:
    print("No run_date provided — processing all Bronze rows.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transform to Silver

# COMMAND ----------

silver_df = (
    bronze_df
    .select(
        col("order_id"),
        col("product_id"),
        col("customer_id"),
        col("quantity"),
        col("unit_price"),
        spark_round(col("quantity") * col("unit_price"), 2).alias("total_amount"),
        to_timestamp(col("order_date")).alias("order_date"),
        col("_ingested_at"),
    )
    .dropDuplicates(["order_id"])
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Append to Silver

# COMMAND ----------

writer = silver_df.write.format("delta").mode("append")
if SILVER_SALES_LOCATION:
    writer = writer.option("path", SILVER_SALES_LOCATION)
writer.saveAsTable(SILVER_SALES)

# COMMAND ----------

count = spark.table(SILVER_SALES).count()
print(f"Silver sales table '{SILVER_SALES}' now has {count} rows.")
