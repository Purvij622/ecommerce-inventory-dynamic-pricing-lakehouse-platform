# Databricks notebook source
# ============================================================
# Project  : Enterprise E-Commerce Lakehouse Platform
# Notebook : 04_gold_layer
# Layer    : Gold
# Author   : Purvi Jain
#
# Purpose:
# Create business-ready analytical datasets for reporting
# and Power BI dashboards.
# ============================================================

from pyspark.sql.functions import *
from pyspark.sql.types import *

print("Gold Layer Started...")

# COMMAND ----------

spark.sql("USE CATALOG dbw_ecommerce_lakehouse_classic")
spark.sql("USE SCHEMA ecommerce")

# COMMAND ----------

silver_path = "abfss://silver@stecomlakehouse01.dfs.core.windows.net/amazon_silver"

gold_df = spark.read.format("delta").load(silver_path)

display(gold_df)

# COMMAND ----------

gold_df = (
    gold_df
    .withColumn(
        "price_saved",
        round(col("actual_price") - col("discounted_price"), 2)
    )
    .withColumn(
        "discount_bucket",
        when(col("discount_percentage") < 20, "0-20%")
        .when(col("discount_percentage") < 40, "20-40%")
        .when(col("discount_percentage") < 60, "40-60%")
        .otherwise("60%+")
    )
)

display(gold_df)

# COMMAND ----------

category_summary = gold_df.groupBy("category").agg(

    count("*").alias("total_products"),

    round(avg("rating"),2).alias("avg_rating"),

    round(avg("discount_percentage"),2).alias("avg_discount"),

    round(avg("discounted_price"),2).alias("avg_price")

)

display(category_summary)

# COMMAND ----------

top_rated = (
    gold_df
    .orderBy(col("rating").desc())
    .limit(20)
)

display(top_rated)

# COMMAND ----------

highest_discount = (
    gold_df
    .orderBy(col("discount_percentage").desc())
    .limit(20)
)

display(highest_discount)

# COMMAND ----------

gold_kpi = gold_df.select(

    count("*").alias("total_products"),

    round(avg("rating"),2).alias("average_rating"),

    round(avg("discount_percentage"),2).alias("average_discount"),

    round(max("actual_price"),2).alias("maximum_price"),

    round(min("discounted_price"),2).alias("minimum_price"),

    countDistinct("category").alias("total_categories")

)

display(gold_kpi)

# COMMAND ----------

gold_base_path = "abfss://gold@stecomlakehouse01.dfs.core.windows.net/"

gold_df.write.format("delta").mode("overwrite").save(gold_base_path + "gold_product_analytics")

category_summary.write.format("delta").mode("overwrite").save(gold_base_path + "gold_category_summary")

top_rated.write.format("delta").mode("overwrite").save(gold_base_path + "gold_top_rated")

highest_discount.write.format("delta").mode("overwrite").save(gold_base_path + "gold_highest_discount")

gold_kpi.write.format("delta").mode("overwrite").save(gold_base_path + "gold_kpi")

print("Gold Delta Tables Created Successfully.")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS gold_product_analytics
USING DELTA
LOCATION 'abfss://gold@stecomlakehouse01.dfs.core.windows.net/gold_product_analytics'
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS gold_category_summary
USING DELTA
LOCATION 'abfss://gold@stecomlakehouse01.dfs.core.windows.net/gold_category_summary'
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS gold_top_rated
USING DELTA
LOCATION 'abfss://gold@stecomlakehouse01.dfs.core.windows.net/gold_top_rated'
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS gold_highest_discount
USING DELTA
LOCATION 'abfss://gold@stecomlakehouse01.dfs.core.windows.net/gold_highest_discount'
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS gold_kpi
USING DELTA
LOCATION 'abfss://gold@stecomlakehouse01.dfs.core.windows.net/gold_kpi'
""")

print("Gold Tables Registered Successfully.")

# COMMAND ----------

display(spark.sql("SELECT * FROM gold_product_analytics LIMIT 10"))

display(spark.sql("SELECT * FROM gold_category_summary"))

display(spark.sql("SELECT * FROM gold_top_rated"))

display(spark.sql("SELECT * FROM gold_highest_discount"))

display(spark.sql("SELECT * FROM gold_kpi"))