# Databricks notebook source
jdbc_hostname = "sql-ecommerce-purvi583.database.windows.net"
jdbc_port = 1433
database_name = "ecommerce-db"

username = "sqladmin"
password = "Purvi@123"

# COMMAND ----------

jdbc_url = f"""
jdbc:sqlserver://{jdbc_hostname}:{jdbc_port};
database={database_name};
encrypt=true;
trustServerCertificate=false;
hostNameInCertificate=*.database.windows.net;
loginTimeout=30;
"""

# COMMAND ----------

connection_properties = {
    "user": username,
    "password": password,
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}

# COMMAND ----------

try:
    spark.read.jdbc(
        url=jdbc_url,
        table="INFORMATION_SCHEMA.TABLES",
        properties=connection_properties
    ).show(5)

    print("Connection Successful ✅")

except Exception as e:
    print(e)

# COMMAND ----------

spark.version

# COMMAND ----------

jdbc_hostname = "sql-ecommerce-purvi583.database.windows.net"
jdbc_port = 1433
database_name = "ecommerce-db"

jdbc_url = (
    f"jdbc:sqlserver://{jdbc_hostname}:{jdbc_port};"
    f"database={database_name};"
    "encrypt=true;"
    "trustServerCertificate=true;"
)

connection_properties = {
    "user": "sqladmin",
    "password": "Purvi@123",
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}

df = spark.read.jdbc(
    url=jdbc_url,
    table="INFORMATION_SCHEMA.TABLES",
    properties=connection_properties
)

df.show()

# COMMAND ----------

display(dbutils.fs.ls("/mnt/gold"))

# COMMAND ----------

display(dbutils.fs.ls("dbfs:/mnt/gold"))

# COMMAND ----------

spark.sql("SHOW CATALOGS").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW SCHEMAS IN main").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW TABLES IN main.default").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW SCHEMAS IN dbw_ecommerce_lakehouse_classic").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW TABLES IN dbw_ecommerce_lakehouse_classic.default").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW TABLES IN dbw_ecommerce_lakehouse_classic.ecommerce").show(truncate=False)

# COMMAND ----------

gold_df = spark.table(
    "dbw_ecommerce_lakehouse_classic.ecommerce.gold_category_summary"
)

display(gold_df)

# COMMAND ----------

gold_df.write.jdbc(
    url=jdbc_url,
    table="dbo.gold_category_summary",
    mode="overwrite",
    properties=connection_properties
)

print("✅ gold_category_summary loaded successfully into Azure SQL")

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="dbo.gold_category_summary",
    properties=connection_properties
).show()

# COMMAND ----------

gold_tables = [
    "gold_category_summary",
    "gold_highest_discount",
    "gold_kpi",
    "gold_product_analytics",
    "gold_top_rated"
]

for table in gold_tables:
    df = spark.table(f"dbw_ecommerce_lakehouse_classic.ecommerce.{table}")

    df.write.jdbc(
        url=jdbc_url,
        table=f"dbo.{table}",
        mode="overwrite",
        properties=connection_properties
    )

    print(f"✅ {table} loaded successfully")

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="dbo.gold_kpi",
    properties=connection_properties
).show()

# COMMAND ----------

spark.table("dbw_ecommerce_lakehouse_classic.ecommerce.gold_category_summary").count()

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="dbo.gold_category_summary",
    properties=connection_properties
).count()

# COMMAND ----------

spark.sql("""
SHOW TABLES IN dbw_ecommerce_lakehouse_classic.ecommerce
""").show(truncate=False)

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="""
    (
    SELECT TABLE_NAME
    FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA='dbo'
    ) x
    """,
    properties=connection_properties
).show(truncate=False)

# COMMAND ----------

tables = [
    "gold_category_summary",
    "gold_highest_discount",
    "gold_kpi",
    "gold_product_analytics",
    "gold_top_rated"
]

for t in tables:
    print(f"\n===== {t} =====")
    spark.read.jdbc(
        url=jdbc_url,
        table=f"dbo.{t}",
        properties=connection_properties
    ).show(5)

# COMMAND ----------

print(jdbc_url)

# COMMAND ----------

print(connection_properties)

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="""
    (
        SELECT DB_NAME() AS CurrentDB
    ) x
    """,
    properties=connection_properties
).show()

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="""
    (
        SELECT TABLE_NAME
        FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA='dbo'
    ) x
    """,
    properties=connection_properties
).show(truncate=False)

# COMMAND ----------

try:
    df = spark.read.jdbc(
        url=jdbc_url,
        table="INFORMATION_SCHEMA.TABLES",
        properties=connection_properties
    )

    df.show(5)

except Exception as e:
    print(e)

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="INFORMATION_SCHEMA.TABLES",
    properties=connection_properties
).show(5, truncate=False)

# COMMAND ----------

spark.version

# COMMAND ----------

sc._jvm.java.lang.Class.forName("com.microsoft.sqlserver.jdbc.SQLServerDriver")
print("Driver Loaded Successfully")

# COMMAND ----------

jdbc_url = (
    "jdbc:sqlserver://sql-ecommerce-purvi583.database.windows.net:1433;"
    "databaseName=ecommerce-db;"
    "encrypt=true;"
    "trustServerCertificate=false;"
    "hostNameInCertificate=*.database.windows.net;"
    "loginTimeout=30;"
)

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="INFORMATION_SCHEMA.TABLES",
    properties=connection_properties
).show(5, truncate=False)

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="dbo.gold_kpi",
    properties=connection_properties
).show()

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="dbo.gold_category_summary",
    properties=connection_properties
).show(5)

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="dbo.gold_top_rated",
    properties=connection_properties
).count()

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="dbo.gold_highest_discount",
    properties=connection_properties
).count()

# COMMAND ----------

spark.sql("""
SHOW CREATE TABLE dbw_ecommerce_lakehouse_classic.ecommerce.silver_products
""").show(truncate=False)

# COMMAND ----------

spark.table("dbw_ecommerce_lakehouse_classic.ecommerce.silver_products") \
.select("product_id","product_name") \
.show(10, truncate=False)

# COMMAND ----------

from pyspark.sql import Row

incremental_data = [

    # Existing Product (UPDATE)
    Row(
        product_id="B08N5WRWNW",
        product_name="Updated Product",
        category="Electronics|Accessories",
        discounted_price=799.0,
        actual_price=999.0,
        discount_percentage=20.0,
        rating=4.8,
        rating_count=1500,
        about_product="Updated product description",
        user_id="U1001",
        user_name="Purvi",
        review_id="R1001",
        review_title="Excellent",
        review_content="Updated Review",
        img_link="img1",
        product_link="link1"
    ),

    # New Product (INSERT)
    Row(
        product_id="NEW10001",
        product_name="Wireless Keyboard",
        category="Electronics|Accessories",
        discounted_price=999.0,
        actual_price=1499.0,
        discount_percentage=33.0,
        rating=4.7,
        rating_count=320,
        about_product="Wireless keyboard",
        user_id="U2001",
        user_name="Purvi",
        review_id="R2001",
        review_title="Very Good",
        review_content="Worth buying",
        img_link="img2",
        product_link="link2"
    )
]

incremental_df = spark.createDataFrame(incremental_data)

incremental_df.show(truncate=False)

# COMMAND ----------

spark.read.jdbc(
    url=jdbc_url,
    table="dbo.gold_kpi",
    properties=connection_properties
).count()

# COMMAND ----------

spark.table(
"dbw_ecommerce_lakehouse_classic.ecommerce.gold_kpi"
).count()