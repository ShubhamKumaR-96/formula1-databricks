# Databricks notebook source
# MAGIC %md
# MAGIC # Setup - Create Databases & Prepare Data
# MAGIC ## Formula 1 Project

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Create Bronze, Silver, Gold Databases (Schemas)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE DATABASE IF NOT EXISTS f1_bronze
# MAGIC LOCATION 'dbfs:/FileStore/f1/bronze/';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE DATABASE IF NOT EXISTS f1_silver
# MAGIC LOCATION 'dbfs:/FileStore/f1/silver/';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE DATABASE IF NOT EXISTS f1_gold
# MAGIC LOCATION 'dbfs:/FileStore/f1/gold/';

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Upload CSV Data Instructions
# MAGIC
# MAGIC **Dataset**: Ergast Formula 1 Dataset
# MAGIC
# MAGIC **How to upload:**
# MAGIC 1. Download dataset from: https://www.kaggle.com/datasets/rohanrao/formula-1-world-championship-1950-2024
# MAGIC 2. In Databricks UI: Sidebar → Data → Add Data → Upload File
# MAGIC 3. Upload each CSV file
# MAGIC 4. They will land in `dbfs:/FileStore/tables/<filename>`
# MAGIC
# MAGIC **Required files:**
# MAGIC - circuits.csv
# MAGIC - constructors.csv
# MAGIC - drivers.csv
# MAGIC - races.csv
# MAGIC - results.csv
# MAGIC - lap_times.csv
# MAGIC - pit_stops.csv
# MAGIC - qualifying.csv
# MAGIC - seasons.csv
# MAGIC - status.csv

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Verify Files are Uploaded

# COMMAND ----------

display(dbutils.fs.ls("dbfs:/FileStore/tables/"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Run These Notebooks in Order
# MAGIC
# MAGIC 1. ✅ `00_setup_data` (this notebook)
# MAGIC 2. ▶️ `01_bronze_ingestion` — Raw → Bronze Delta
# MAGIC 3. ▶️ `02_silver_transformations` — Bronze → Silver (cleaned)
# MAGIC 4. ▶️ `03_gold_aggregations` — Silver → Gold (analytics)
# MAGIC 5. ▶️ `04_analytics_queries` — Explore Gold tables
