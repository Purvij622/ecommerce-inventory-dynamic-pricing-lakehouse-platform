# Databricks notebook source
# ============================================================
# Project  : Enterprise E-Commerce Lakehouse Platform
# Notebook : 03_silver_transformation
# Layer    : Silver
# Author   : Purvi Jain
# ============================================================

from pyspark.sql.functions import *
from pyspark.sql.types import *

print("Silver Layer Started...")

# COMMAND ----------

spark.sql("USE CATALOG dbw_ecommerce_lakehouse_classic")
spark.sql("USE SCHEMA ecommerce")

# COMMAND ----------

bronze_path = "abfss://bronze@stecomlakehouse01.dfs.core.windows.net/amazon_bronze"

silver_df = spark.read.format("delta").load(bronze_path)

display(silver_df)

# COMMAND ----------

silver_df = (
    silver_df

    .withColumn(
        "discounted_price",
        regexp_replace(col("discounted_price"), "[₹,]", "").cast("double")
    )

    .withColumn(
        "actual_price",
        regexp_replace(col("actual_price"), "[₹,]", "").cast("double")
    )

    .withColumn(
        "discount_percentage",
        when(
            trim(col("discount_percentage")).rlike("^[0-9.]+%?$"),
            regexp_replace(trim(col("discount_percentage")), "%", "").cast("double")
        ).otherwise(None)
    )

    .withColumn(
        "rating",
        when(
            trim(col("rating")).rlike("^[0-9.]+$"),
            col("rating").cast("double")
        ).otherwise(None)
    )

    .withColumn(
        "rating_count",
        regexp_replace(col("rating_count"), ",", "").cast("int")
    )
)

# COMMAND ----------

silver_df = silver_df.dropDuplicates()

print("Duplicates Removed Successfully")

# COMMAND ----------

string_cols = [
    field.name
    for field in silver_df.schema.fields
    if isinstance(field.dataType, StringType)
]

for c in string_cols:
    silver_df = silver_df.withColumn(c, trim(col(c)))

print("Whitespace Cleaned")

# COMMAND ----------

print("="*40)
print("DATA QUALITY REPORT")
print("="*40)

print("Total Records :", silver_df.count())
print("Total Columns :", len(silver_df.columns))

print("="*40)

# COMMAND ----------

silver_path = "abfss://silver@stecomlakehouse01.dfs.core.windows.net/amazon_silver"

silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(silver_path)

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS silver_products
USING DELTA
LOCATION 'abfss://silver@stecomlakehouse01.dfs.core.windows.net/amazon_silver'
""")

# COMMAND ----------

display(spark.sql("SELECT * FROM silver_products LIMIT 10"))