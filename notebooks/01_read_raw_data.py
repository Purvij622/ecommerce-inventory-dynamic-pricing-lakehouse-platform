# Databricks notebook source
# ============================================================
# Project  : E-Commerce Inventory & Dynamic Pricing Lakehouse
# Notebook : 01_read_raw_data
# Layer    : Raw
# Author   : Purvi Jain
# ============================================================

from pyspark.sql.functions import *

print("Reading Raw Dataset...")

# COMMAND ----------

raw_path = "abfss://raw@stecomlakehouse01.dfs.core.windows.net/amazon.csv"

raw_df = (
    spark.read
    .option("header", "true")
    .option("multiLine", "true")
    .option("escape", "\"")
    .csv(raw_path)
)

display(raw_df)

# COMMAND ----------

print("Total Records :", raw_df.count())
print("Total Columns :", len(raw_df.columns))

# COMMAND ----------

raw_df.printSchema()

# COMMAND ----------

display(raw_df.describe())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC - Raw data loaded successfully
# MAGIC - Schema verified
# MAGIC - Record count validated
# MAGIC - Ready for Bronze Layer
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW EXTERNAL LOCATIONS;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC USE CATALOG dbw_ecommerce_lakehouse_classic;
# MAGIC
# MAGIC SHOW SCHEMAS;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS;

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG dbw_ecommerce_lakehouse_classic;
# MAGIC USE SCHEMA ecommerce;