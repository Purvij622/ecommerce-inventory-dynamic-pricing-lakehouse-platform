# ⚙ Pipeline Execution Order

```
Amazon CSV Dataset

        │

        ▼

Azure Data Factory Pipeline

        │

        ▼

01_Read_Raw_Data

        │

        ▼

02_Bronze_Layer

        │

        ▼

03_Silver_Transformation

        │

        ▼

05_Data_Quality_Report

        │

        ▼

04_Gold_Layer

        │

        ▼

06_Load_Gold_To_AzureSQL

        │

        ▼

07_Incremental_Load (MERGE)

        │

        ▼

Azure SQL Database

        │

        ▼

Power BI Dashboard