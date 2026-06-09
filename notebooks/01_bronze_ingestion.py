# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer - Raw Data Ingestion
# MAGIC ## Formula 1 Dataset
# MAGIC
# MAGIC **Objective**: Ingest raw CSV files from DBFS into Bronze Delta tables.
# MAGIC **Source**: Ergast F1 Dataset / Kaggle

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Config & Cleanup

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

base_path = "dbfs:/FileStore/tables/f1/"
bronze_path = "dbfs:/FileStore/f1/bronze/"

tables = {
    "circuits": "circuits.csv",
    "constructors": "constructors.csv",
    "drivers": "drivers.csv",
    "races": "races.csv",
    "results": "results.csv",
    "lap_times": "lap_times.csv",
    "pit_stops": "pit_stops.csv",
    "qualifying": "qualifying.csv",
    "seasons": "seasons.csv",
    "status": "status.csv"
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Define Schemas

# COMMAND ----------

circuits_schema = StructType([
    StructField("circuitId", IntegerType(), True),
    StructField("circuitRef", StringType(), True),
    StructField("name", StringType(), True),
    StructField("location", StringType(), True),
    StructField("country", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lng", DoubleType(), True),
    StructField("alt", IntegerType(), True),
    StructField("url", StringType(), True)
])

constructors_schema = StructType([
    StructField("constructorId", IntegerType(), True),
    StructField("constructorRef", StringType(), True),
    StructField("name", StringType(), True),
    StructField("nationality", StringType(), True),
    StructField("url", StringType(), True)
])

drivers_schema = StructType([
    StructField("driverId", IntegerType(), True),
    StructField("driverRef", StringType(), True),
    StructField("number", IntegerType(), True),
    StructField("code", StringType(), True),
    StructField("forename", StringType(), True),
    StructField("surname", StringType(), True),
    StructField("dob", DateType(), True),
    StructField("nationality", StringType(), True),
    StructField("url", StringType(), True)
])

races_schema = StructType([
    StructField("raceId", IntegerType(), True),
    StructField("year", IntegerType(), True),
    StructField("round", IntegerType(), True),
    StructField("circuitId", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("date", DateType(), True),
    StructField("time", StringType(), True),
    StructField("url", StringType(), True),
    StructField("fp1_date", DateType(), True),
    StructField("fp1_time", StringType(), True),
    StructField("fp2_date", DateType(), True),
    StructField("fp2_time", StringType(), True),
    StructField("fp3_date", DateType(), True),
    StructField("fp3_time", StringType(), True),
    StructField("quali_date", DateType(), True),
    StructField("quali_time", StringType(), True),
    StructField("sprint_date", DateType(), True),
    StructField("sprint_time", StringType(), True)
])

results_schema = StructType([
    StructField("resultId", IntegerType(), True),
    StructField("raceId", IntegerType(), True),
    StructField("driverId", IntegerType(), True),
    StructField("constructorId", IntegerType(), True),
    StructField("number", IntegerType(), True),
    StructField("grid", IntegerType(), True),
    StructField("position", IntegerType(), True),
    StructField("positionText", StringType(), True),
    StructField("positionOrder", IntegerType(), True),
    StructField("points", FloatType(), True),
    StructField("laps", IntegerType(), True),
    StructField("time", StringType(), True),
    StructField("milliseconds", IntegerType(), True),
    StructField("fastestLap", IntegerType(), True),
    StructField("rank", IntegerType(), True),
    StructField("fastestLapTime", StringType(), True),
    StructField("fastestLapSpeed", StringType(), True),
    StructField("statusId", IntegerType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Ingest All Tables

# COMMAND ----------

def ingest_csv_to_bronze(table_name, filename, schema):
    df = (spark.read
          .format("csv")
          .option("header", "true")
          .schema(schema)
          .load(f"{base_path}{filename}"))

    output_path = f"{bronze_path}{table_name}"
    (df.write
     .format("delta")
     .mode("overwrite")
     .option("path", output_path)
     .saveAsTable(f"f1_bronze.{table_name}"))

    row_count = df.count()
    print(f"✓ {table_name}: {row_count} rows → {output_path}")

# Ingest each table
for table, filename in tables.items():
    schema = locals()[f"{table}_schema"]
    ingest_csv_to_bronze(table, filename, schema)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Verify Bronze Tables

# COMMAND ----------

display(spark.sql("SHOW TABLES IN f1_bronze"))

# COMMAND ----------

for table in tables:
    spark.sql(f"SELECT COUNT(*) as count FROM f1_bronze.{table}").show()
