# Databricks notebook source
# ============================================================
# Project  : Enterprise E-Commerce Lakehouse Platform
# Notebook : 05_data_quality_report
# Layer    : Data Quality
# Author   : Purvi Jain
#
# Purpose:
# Generate Data Quality Report for the Silver Layer
# ============================================================

from pyspark.sql.functions import *
from pyspark.sql.types import *

print("Data Quality Report Started...")

# COMMAND ----------

spark.sql("USE CATALOG dbw_ecommerce_lakehouse_classic")
spark.sql("USE SCHEMA ecommerce")

# COMMAND ----------

silver_df = spark.read.format("delta").load(
    "abfss://silver@stecomlakehouse01.dfs.core.windows.net/amazon_silver"
)

display(silver_df)

# COMMAND ----------

total_records = silver_df.count()

print(f"Total Records : {total_records}")

# COMMAND ----------

null_report = silver_df.select([
    count(when(col(c).isNull(), c)).alias(c)
    for c in silver_df.columns
])

display(null_report)

# COMMAND ----------

duplicate_records = (
    silver_df.groupBy("product_id")
    .count()
    .filter(col("count") > 1)
)

display(duplicate_records)

# COMMAND ----------

invalid_rating = silver_df.filter(
    (col("rating") < 1) | (col("rating") > 5)
)

invalid_price = silver_df.filter(
    col("discounted_price") <= 0
)

print("Invalid Ratings :", invalid_rating.count())
print("Invalid Prices :", invalid_price.count())

# COMMAND ----------

import builtins

duplicate_count = duplicate_records.count()
invalid_rating_count = invalid_rating.count()
invalid_price_count = invalid_price.count()

print("Total Records:", total_records)
print("Duplicate Count:", duplicate_count)
print("Invalid Rating Count:", invalid_rating_count)
print("Invalid Price Count:", invalid_price_count)

if total_records > 0:
    quality_score = builtins.round(
        (
            total_records
            - duplicate_count
            - invalid_rating_count
            - invalid_price_count
        ) / total_records * 100,
        2
    )
else:
    quality_score = 0.0

print("=" * 50)
print("DATA QUALITY SCORE")
print("=" * 50)
print(f"Total Records          : {total_records}")
print(f"Duplicate Records      : {duplicate_count}")
print(f"Invalid Ratings        : {invalid_rating_count}")
print(f"Invalid Prices         : {invalid_price_count}")
print(f"Data Quality Score     : {quality_score}%")
print("=" * 50)

# COMMAND ----------

from pyspark.sql import Row

summary_data = [
    Row(Check="Total Records", Value=str(total_records)),
    Row(Check="Duplicate Records", Value=str(duplicate_count)),
    Row(Check="Invalid Ratings", Value=str(invalid_rating_count)),
    Row(Check="Invalid Prices", Value=str(invalid_price_count)),
    Row(Check="Data Quality Score", Value=f"{quality_score}%")
]

quality_report = spark.createDataFrame(summary_data)

display(quality_report)

# COMMAND ----------

quality_path = "abfss://gold@stecomlakehouse01.dfs.core.windows.net/data_quality_report"

quality_report.write \
    .format("delta") \
    .mode("overwrite") \
    .save(quality_path)

print("Data Quality Report saved successfully.")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS data_quality_report
USING DELTA
LOCATION 'abfss://gold@stecomlakehouse01.dfs.core.windows.net/data_quality_report'
""")

display(spark.sql("SELECT * FROM data_quality_report"))