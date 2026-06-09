# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer - Data Cleaning & Transformation
# MAGIC ## Formula 1 Project

# COMMAND ----------

from pyspark.sql.functions import *

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Clean & Transform Circuits

# COMMAND ----------

circuits_clean = (spark.table("f1_bronze.circuits")
    .withColumnRenamed("circuitId", "circuit_id")
    .withColumnRenamed("circuitRef", "circuit_ref")
    .select("circuit_id", "circuit_ref", "name", "location", "country", "lat", "lng", "alt")
)

circuits_clean.write.format("delta").mode("overwrite").saveAsTable("f1_silver.circuits")
print(f"✓ f1_silver.circuits: {circuits_clean.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Clean & Transform Drivers

# COMMAND ----------

drivers_clean = (spark.table("f1_bronze.drivers")
    .withColumnRenamed("driverId", "driver_id")
    .withColumnRenamed("driverRef", "driver_ref")
    .withColumn("full_name", concat(col("forename"), lit(" "), col("surname")))
    .withColumn("age", floor(datediff(current_date(), col("dob")) / 365))
    .select("driver_id", "driver_ref", "number", "code", "full_name", "forename", "surname", "dob", "age", "nationality")
)

drivers_clean.write.format("delta").mode("overwrite").saveAsTable("f1_silver.drivers")
print(f"✓ f1_silver.drivers: {drivers_clean.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Clean & Transform Races

# COMMAND ----------

races_clean = (spark.table("f1_bronze.races")
    .withColumnRenamed("raceId", "race_id")
    .withColumnRenamed("circuitId", "circuit_id")
    .withColumnRenamed("fp1_date", "fp1_date")
    .withColumnRenamed("fp2_date", "fp2_date")
    .withColumnRenamed("fp3_date", "fp3_date")
    .withColumnRenamed("quali_date", "quali_date")
    .withColumnRenamed("sprint_date", "sprint_date")
    .select("race_id", "year", "round", "circuit_id", "name", "date", "time")
)

races_clean.write.format("delta").mode("overwrite").saveAsTable("f1_silver.races")
print(f"✓ f1_silver.races: {races_clean.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Clean & Transform Results (with valid driver/constructor/race checks)

# COMMAND ----------

results_clean = (spark.table("f1_bronze.results")
    .withColumnRenamed("resultId", "result_id")
    .withColumnRenamed("raceId", "race_id")
    .withColumnRenamed("driverId", "driver_id")
    .withColumnRenamed("constructorId", "constructor_id")
    .withColumnRenamed("positionOrder", "position_order")
    .withColumnRenamed("positionText", "position_text")
    .withColumnRenamed("fastestLap", "fastest_lap")
    .withColumnRenamed("fastestLapTime", "fastest_lap_time")
    .withColumnRenamed("fastestLapSpeed", "fastest_lap_speed")
    .withColumnRenamed("statusId", "status_id")
    .filter(col("position").isNotNull())
    .select("result_id", "race_id", "driver_id", "constructor_id",
            "grid", "position", "position_order", "points", "laps",
            "milliseconds", "fastest_lap", "rank", "fastest_lap_time",
            "fastest_lap_speed", "status_id")
)

results_clean.write.format("delta").mode("overwrite").saveAsTable("f1_silver.results")
print(f"✓ f1_silver.results: {results_clean.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Clean Constructors

# COMMAND ----------

constructors_clean = (spark.table("f1_bronze.constructors")
    .withColumnRenamed("constructorId", "constructor_id")
    .withColumnRenamed("constructorRef", "constructor_ref")
    .select("constructor_id", "constructor_ref", "name", "nationality")
)

constructors_clean.write.format("delta").mode("overwrite").saveAsTable("f1_silver.constructors")
print(f"✓ f1_silver.constructors: {constructors_clean.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6. Verify Silver Layer

# COMMAND ----------

display(spark.sql("SHOW TABLES IN f1_silver"))

# COMMAND ----------

for table in ["circuits", "drivers", "races", "results", "constructors"]:
    spark.sql(f"SELECT COUNT(*) as count FROM f1_silver.{table}").show()
