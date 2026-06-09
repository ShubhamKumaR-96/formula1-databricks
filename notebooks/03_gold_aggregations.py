# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer - Aggregations & Analytics
# MAGIC ## Formula 1 Project

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Driver Standings Per Season

# COMMAND ----------

driver_standings = (spark.table("f1_silver.results")
    .join(spark.table("f1_silver.races"), "race_id")
    .join(spark.table("f1_silver.drivers"), "driver_id")
    .groupBy("year", "driver_id", "full_name", "nationality")
    .agg(
        sum("points").alias("total_points"),
        count("*").alias("races_entered"),
        sum(when(col("position") == 1, 1).otherwise(0)).alias("wins"),
        sum(when(col("position") <= 3, 1).otherwise(0)).alias("podiums"),
        avg("position").alias("avg_finish_position"),
        max("position_order").alias("best_position")
    )
)

driver_standings.write.format("delta").mode("overwrite").saveAsTable("f1_gold.driver_standings")
print(f"✓ f1_gold.driver_standings: {driver_standings.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Constructor Standings Per Season

# COMMAND ----------

constructor_standings = (spark.table("f1_silver.results")
    .join(spark.table("f1_silver.races"), "race_id")
    .join(spark.table("f1_silver.constructors"), "constructor_id")
    .groupBy("year", "constructor_id", "name")
    .agg(
        sum("points").alias("total_points"),
        count("*").alias("races_entered"),
        sum(when(col("position") == 1, 1).otherwise(0)).alias("wins"),
        sum(when(col("position") <= 3, 1).otherwise(0)).alias("podiums"),
        avg("position").alias("avg_finish_position")
    )
)

constructor_standings.write.format("delta").mode("overwrite").saveAsTable("f1_gold.constructor_standings")
print(f"✓ f1_gold.constructor_standings: {constructor_standings.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Race Results Summary

# COMMAND ----------

race_results = (spark.table("f1_silver.results")
    .join(spark.table("f1_silver.races"), "race_id")
    .join(spark.table("f1_silver.drivers"), "driver_id")
    .join(spark.table("f1_silver.constructors"), "constructor_id")
    .join(spark.table("f1_silver.circuits"), "circuit_id")
    .select(
        "race_id", "year", "round", "name", "circuit_ref",
        "driver_id", "full_name", "constructor_ref",
        "grid", "position", "points", "laps",
        "milliseconds", "fastest_lap", "fastest_lap_time"
    )
)

race_results.write.format("delta").mode("overwrite").saveAsTable("f1_gold.race_results")
print(f"✓ f1_gold.race_results: {race_results.count()} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Dominant Drivers (most wins all time)

# COMMAND ----------

dominant_drivers = (driver_standings
    .groupBy("driver_id", "full_name")
    .agg(
        sum("total_points").alias("career_points"),
        sum("wins").alias("total_wins"),
        sum("podiums").alias("total_podiums"),
        sum("races_entered").alias("total_races"),
        round(avg("avg_finish_position"), 2).alias("career_avg_position")
    )
    .orderBy(col("total_wins").desc())
)

dominant_drivers.write.format("delta").mode("overwrite").saveAsTable("f1_gold.dominant_drivers")
display(dominant_drivers.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Verify Gold Layer

# COMMAND ----------

display(spark.sql("SHOW TABLES IN f1_gold"))
