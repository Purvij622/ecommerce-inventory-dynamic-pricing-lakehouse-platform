# Databricks notebook source
from pyspark.sql import Row

incremental_data = [

    # Existing Product (UPDATE)
    Row(
        product_id="B08BG4M4N7",
        product_name="PRUSHTI COVER AND BAGS - Updated Version",
        category="Electronics|Accessories",
        discounted_price=399.0,
        actual_price=499.0,
        discount_percentage=20.0,
        rating=4.9,
        rating_count=2500,
        about_product="Updated product description",
        user_id="U1001",
        user_name="Purvi",
        review_id="R1001",
        review_title="Excellent Product",
        review_content="Updated review after incremental load",
        img_link="updated_image",
        product_link="updated_link"
    ),

    # New Product (INSERT)
    Row(
        product_id="NEW10001",
        product_name="Wireless Mechanical Keyboard",
        category="Electronics|Accessories",
        discounted_price=2499.0,
        actual_price=3499.0,
        discount_percentage=29.0,
        rating=4.7,
        rating_count=350,
        about_product="Premium Wireless Mechanical Keyboard",
        user_id="U2001",
        user_name="Purvi",
        review_id="R2001",
        review_title="Excellent",
        review_content="New Product Added",
        img_link="keyboard_image",
        product_link="keyboard_link"
    )
]

incremental_df = spark.createDataFrame(incremental_data)

display(incremental_df)

# COMMAND ----------

incremental_df.createOrReplaceTempView("incremental_products")

# COMMAND ----------

spark.sql("""
MERGE INTO dbw_ecommerce_lakehouse_classic.ecommerce.silver_products AS target

USING incremental_products AS source

ON target.product_id = source.product_id

WHEN MATCHED THEN
UPDATE SET *

WHEN NOT MATCHED THEN
INSERT *
""")

# COMMAND ----------

display(
    spark.sql("""
    SELECT *
    FROM dbw_ecommerce_lakehouse_classic.ecommerce.silver_products
    WHERE product_id='B08BG4M4N7'
    """)
)

# COMMAND ----------

display(
    spark.sql("""
    SELECT *
    FROM dbw_ecommerce_lakehouse_classic.ecommerce.silver_products
    WHERE product_id='NEW10001'
    """)
)