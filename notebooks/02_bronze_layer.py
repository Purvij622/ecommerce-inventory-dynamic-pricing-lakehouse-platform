# Databricks notebook source
# ============================================================
# Project  : E-Commerce Inventory & Dynamic Pricing Lakehouse Platform
# Notebook : 02_bronze_layer
# Layer    : Bronze
# Author   : Purvi Jain
# ============================================================

from pyspark.sql.functions import *

print("Bronze Layer Started Successfully 🚀")

# COMMAND ----------

spark.sql("USE CATALOG dbw_ecommerce_lakehouse_classic")
spark.sql("USE SCHEMA ecommerce")

# COMMAND ----------

raw_path = "abfss://raw@stecomlakehouse01.dfs.core.windows.net/amazon.csv"

bronze_df = (
    spark.read
    .option("header", "true")
    .option("multiLine", "true")
    .option("escape", "\"")
    .csv(raw_path)
)

display(bronze_df)

# COMMAND ----------

print("Total Records :", bronze_df.count())
print("Total Columns :", len(bronze_df.columns))

bronze_df.printSchema()

# COMMAND ----------

bronze_path = "abfss://bronze@stecomlakehouse01.dfs.core.windows.net/amazon_bronze"

bronze_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(bronze_path)

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS bronze_products
USING DELTA
LOCATION 'abfss://bronze@stecomlakehouse01.dfs.core.windows.net/amazon_bronze'
""")

# COMMAND ----------

display(spark.sql("SELECT * FROM bronze_products LIMIT 10"))