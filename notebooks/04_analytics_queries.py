# Databricks notebook source
# MAGIC %md
# MAGIC # Analytics Queries - Data Insights
# MAGIC ## Formula 1 Project

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Who won the 2023 Championship?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT year, full_name, total_points, wins, podiums
# MAGIC FROM f1_gold.driver_standings
# MAGIC WHERE year = 2023
# MAGIC ORDER BY total_points DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Constructors Championship 2023

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT year, name, total_points, wins, podiums
# MAGIC FROM f1_gold.constructor_standings
# MAGIC WHERE year = 2023
# MAGIC ORDER BY total_points DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Pole Position to Win Conversion Rate

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   full_name,
# MAGIC   COUNT(*) AS pole_positions,
# MAGIC   SUM(CASE WHEN position = 1 THEN 1 ELSE 0 END) AS wins_from_pole,
# MAGIC   ROUND(SUM(CASE WHEN position = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS pole_to_win_pct
# MAGIC FROM f1_gold.race_results
# MAGIC WHERE grid = 1
# MAGIC GROUP BY full_name
# MAGIC HAVING pole_positions >= 10
# MAGIC ORDER BY pole_to_win_pct DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Best Comeback Drives (won from lowest grid)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT year, name AS grand_prix, full_name, grid, position,
# MAGIC        (grid - position) AS positions_gained
# MAGIC FROM f1_gold.race_results
# MAGIC WHERE position = 1 AND grid > 5
# MAGIC ORDER BY grid DESC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Most Successful Constructor at Each Circuit

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT circuit_ref, constructor_ref, SUM(wins) AS total_wins
# MAGIC FROM (
# MAGIC   SELECT r.circuit_ref, res.constructor_ref,
# MAGIC          CASE WHEN res.position = 1 THEN 1 ELSE 0 END AS wins
# MAGIC   FROM f1_gold.race_results res
# MAGIC   WHERE res.position = 1
# MAGIC ) t
# MAGIC GROUP BY circuit_ref, constructor_ref
# MAGIC ORDER BY circuit_ref, total_wins DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6. Year-over-Year Points Progression (Top Drivers)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT year, full_name, total_points
# MAGIC FROM f1_gold.driver_standings
# MAGIC WHERE full_name IN ('Lewis Hamilton', 'Max Verstappen', 'Fernando Alonso')
# MAGIC ORDER BY year, total_points DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7. Race Winners by Nationality

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT nationality, COUNT(*) AS total_wins
# MAGIC FROM f1_gold.race_results
# MAGIC WHERE position = 1
# MAGIC GROUP BY nationality
# MAGIC ORDER BY total_wins DESC
