# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Analysis and reporting (Gold layer)
# MAGIC
# MAGIC **Purpose:** Query the Gold Delta tables with Spark SQL and PySpark, then create notebook visualizations for reporting.
# MAGIC
# MAGIC This notebook is intended for analytical reporting; it does not train a machine-learning model.

# COMMAND ----------
from pyspark.sql import functions as F

catalog_name = "yashcatalog"
train_gold = f"{catalog_name}.gold.train_summary"
station_gold = f"{catalog_name}.gold.station_summary"

train_df = spark.table(train_gold)
station_df = spark.table(station_gold)

# COMMAND ----------
# Overall reporting metrics.
overall_metrics = train_df.agg(
    F.count("*").alias("train_count"),
    F.sum("schedule_rows").alias("schedule_record_count"),
    F.avg("total_distance_km").alias("average_train_distance_km"),
    F.max("total_distance_km").alias("maximum_train_distance_km"),
    F.avg("number_of_stations").alias("average_stations_per_train")
)
display(overall_metrics)

# COMMAND ----------
# Top trains by recorded cumulative distance.
top_distance = train_df.orderBy(F.desc("total_distance_km")).limit(20)
display(top_distance)

# COMMAND ----------
# Trains with the largest number of scheduled station records.
top_stops = train_df.orderBy(F.desc("number_of_stations")).limit(20)
display(top_stops)

# COMMAND ----------
# Most frequently served stations.
top_stations = station_df.orderBy(F.desc("distinct_train_count")).limit(20)
display(top_stations)

# COMMAND ----------
# SQL reporting examples
# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS train_count,
# MAGIC   ROUND(AVG(total_distance_km), 2) AS avg_distance_km,
# MAGIC   MAX(total_distance_km) AS max_distance_km,
# MAGIC   ROUND(AVG(number_of_stations), 2) AS avg_stations
# MAGIC FROM yashcatalog.gold.train_summary;

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT Station_Code, Station_Name, distinct_train_count, schedule_stop_records
# MAGIC FROM yashcatalog.gold.station_summary
# MAGIC ORDER BY distinct_train_count DESC
# MAGIC LIMIT 20;

# COMMAND ----------
# Visual summaries (Databricks display supports built-in chart configuration).
display(top_distance.select("Train_No", "total_distance_km"))
display(top_stops.select("Train_No", "number_of_stations"))
display(top_stations.select("Station_Name", "distinct_train_count"))

# COMMAND ----------
# Final table inventory / row counts.
for table_name in [train_gold, station_gold]:
    print(f"{table_name}: {spark.table(table_name).count():,} rows")
