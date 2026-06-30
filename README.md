# 🛒 E-Commerce Inventory & Dynamic Pricing Lakehouse Platform

> **End-to-End Azure Data Engineering Project using Azure Data Factory, Azure Databricks, PySpark, Delta Lake, Azure SQL Database & Power BI**

---

# 📌 Project Overview

This project implements a complete **Azure Data Engineering Lakehouse Pipeline** for an Amazon E-Commerce dataset.

The pipeline automates the complete data engineering workflow starting from raw data ingestion to business-ready dashboards by leveraging Azure cloud services and the Medallion Architecture.

The solution performs:

- Data Ingestion
- Data Transformation
- Data Quality Validation
- Gold Layer Analytics
- Azure SQL Integration
- Incremental Loading (MERGE)
- Power BI Dashboard Reporting

---

# 🎯 Project Objectives

✔ Build an end-to-end Azure Data Engineering Pipeline

✔ Implement Medallion Architecture (Bronze, Silver & Gold)

✔ Perform Data Cleaning & Validation

✔ Generate Business-ready Analytical Datasets

✔ Load Gold Layer into Azure SQL Database

✔ Build Interactive Power BI Dashboards

---

# 🛠 Tech Stack

| Technology | Purpose |
|------------|----------|
| Python | Data Processing |
| PySpark | Big Data Transformations |
| Azure Data Lake Storage Gen2 | Data Storage |
| Azure Data Factory | Pipeline Orchestration |
| Azure Databricks | Data Engineering |
| Delta Lake | Lakehouse Storage |
| Unity Catalog | Data Governance |
| Azure SQL Database | Data Warehouse |
| Power BI | Business Intelligence |
| Git & GitHub | Version Control |

---

# 🏗 Project Architecture

```text
Amazon CSV Dataset
        │
        ▼
Azure Data Lake Storage Gen2 (Raw)
        │
        ▼
Azure Data Factory
        │
        ▼
Azure Databricks
        │
        ▼
Bronze Layer
        │
        ▼
Silver Layer
        │
        ▼
Gold Layer
        │
        ▼
Azure SQL Database
        │
        ▼
Power BI Dashboard
```

---

# 🥉 Bronze Layer

The Bronze Layer stores raw data exactly as received.

### Tasks Performed

- Read Raw CSV Data
- Raw Data Validation
- Delta Table Creation
- Data Storage in Bronze Layer

---

# 🥈 Silver Layer

The Silver Layer transforms raw data into clean analytical data.

### Tasks Performed

- Null Value Handling
- Duplicate Removal
- Data Type Conversion
- Data Standardization
- Business Transformations

---

# 🥇 Gold Layer

The Gold Layer contains business-ready datasets for reporting and analytics.

### Gold Tables Generated

- gold_category_summary
- gold_product_analytics
- gold_highest_discount
- gold_top_rated
- gold_kpi

---

# ✅ Data Quality Validation

The Data Quality Notebook validates dataset integrity by checking:

- Null Values
- Duplicate Records
- Invalid Data
- Data Quality Report Generation

---

# 🗄 Azure SQL Integration

Gold Layer tables are loaded into **Azure SQL Database** using a JDBC connection from Azure Databricks.

### Tables Loaded

- gold_category_summary
- gold_product_analytics
- gold_highest_discount
- gold_top_rated
- gold_kpi

After loading, row counts are verified between Databricks and Azure SQL Database.

---

# 🔄 Incremental Loading

The project supports **Incremental Data Loading** using the **MERGE** strategy.

This ensures:

- Faster execution
- Reduced processing time
- Efficient updates
- Insert & Update operations

---

# 📊 Power BI Dashboard

The Power BI report consists of **4 Interactive Dashboard Pages**.

---

## 📈 Page 1 – Executive Overview

### KPIs

- Total Products
- Total Categories
- Average Rating
- Average Discount
- Highest Price
- Lowest Price

### Visuals

- Products by Category
- Category Filter

---

## 📦 Page 2 – Product Analytics

### Visuals

- Top 10 Most Expensive Products
- Top 10 Cheapest Products
- Products by Category
- Discount Distribution
- Rating vs Discount

---

## 💰 Page 3 – Discount Analytics

### Visuals

- Top Discounted Products
- Average Discount by Category
- Discount Bucket Distribution
- Price Saved by Category

---

## ⭐ Page 4 – Customer Rating Dashboard

### Visuals

- Top Rated Products
- Average Rating by Category
- Rating Count Analysis
- Rating vs Rating Count

---

# 📂 Project Folder Structure

```text
E-Commerce Inventory & Dynamic Pricing Lakehouse Platform
│
├── adf_pipeline/
│
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── processed/
│
├── notebooks/
│   ├── 01_read_raw_data
│   ├── 02_bronze_layer
│   ├── 03_silver_transformation
│   ├── 04_gold_layer
│   ├── 05_data_quality_report
│   ├── 06_Load_Gold_To_AzureSQL
│   └── 07_incremental_load
│
├── powerbi/
│
├── sql/
│
├── scripts/
│
├── docs/
│
├── screenshots/
│
├── README.md
│
└── requirements.txt
```

---

# ⚙ Pipeline Execution Order

```
1. Azure Data Factory Pipeline

        ↓

2. Bronze Layer Notebook

        ↓

3. Silver Layer Notebook

        ↓

4. Data Quality Notebook

        ↓

5. Gold Layer Notebook

        ↓

6. Load Gold Layer to Azure SQL Database

        ↓

7. Incremental Load (MERGE)

        ↓

8. Power BI Dashboard
```

---

# 🚀 Key Features

- End-to-End Azure Data Engineering Pipeline
- Lakehouse Architecture
- Delta Lake Implementation
- Data Quality Validation
- Azure SQL Integration
- Incremental Data Loading
- Interactive Power BI Dashboards
- Business-ready Gold Layer
- Modular Notebook Structure
- GitHub Version Controlled

---

## Project Status

✅ Completed Successfully

This project demonstrates an end-to-end Azure Data Engineering pipeline using Azure Data Factory, Azure Databricks, Azure SQL Database, and Power BI following the Medallion Lakehouse Architecture.

# 👩‍💻 Author

## **Purvi Jain**

**Data Engineering Internship Project**

**Azure • Databricks • PySpark • Power BI**

---