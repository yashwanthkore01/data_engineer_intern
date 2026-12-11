# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — PySpark transformations and aggregations (Bronze → Silver → Gold)
# MAGIC
# MAGIC **Purpose:** Read the Bronze Delta table, apply foundational data-quality and type-standardization steps, save a Silver Delta table, and create train-level Gold aggregates.
# MAGIC
# MAGIC The transformations below are based on the columns present in the supplied train-schedule CSV. Confirm any business-specific rules from your original internship implementation before treating them as an exact historical record.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql import Window

catalog_name = "yashcatalog"
bronze_table = f"{catalog_name}.bronze.train_schedule_raw"
silver_table = f"{catalog_name}.silver.train_schedule_clean"
gold_train_table = f"{catalog_name}.gold.train_summary"
gold_station_table = f"{catalog_name}.gold.station_summary"

# COMMAND ----------
bronze_df = spark.table(bronze_table)
print(f"Bronze rows: {bronze_df.count():,}")
bronze_df.printSchema()

# COMMAND ----------
# Normalize column names only where needed; retain the source column naming.
# Cast numeric fields explicitly and trim string fields.
silver_df = (
    bronze_df
    .withColumn("Train_No", F.col("Train_No").cast("long"))
    .withColumn("SN", F.col("SN").cast("int"))
    .withColumn("Route_Number", F.col("Route_Number").cast("int"))
    .withColumn("Distance", F.col("Distance").cast("double"))
    .withColumn("Station_Code", F.trim(F.col("Station_Code").cast("string")))
    .withColumn("Station_Name", F.trim(F.col("Station_Name").cast("string")))
    .withColumn("Arrival_time", F.trim(F.col("Arrival_time").cast("string")))
    .withColumn("Departure_Time", F.trim(F.col("Departure_Time").cast("string")))
)

# Remove exact duplicate records and rows without the key identifiers needed for grouping.
silver_df = (
    silver_df
    .dropDuplicates()
    .filter(F.col("Train_No").isNotNull())
    .filter(F.col("SN").isNotNull())
)

# Parse schedule clock fields. Invalid strings become null rather than silently changing values.
silver_df = (
    silver_df
    .withColumn("arrival_time_parsed", F.to_timestamp("Arrival_time", "HH:mm:ss"))
    .withColumn("departure_time_parsed", F.to_timestamp("Departure_Time", "HH:mm:ss"))
)

# COMMAND ----------
# Write the cleaned/typed dataset to the Silver Delta layer.
(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(silver_table)
)

print(f"Silver table created: {silver_table}")
display(spark.table(silver_table).limit(20))

# COMMAND ----------
# Train-level Gold aggregation.
# The supplied dataset's Distance is cumulative along a train route; max(Distance)
# therefore represents the last recorded cumulative distance for that train.
train_summary = (
    silver_df
    .groupBy("Train_No")
    .agg(
        F.countDistinct("Station_Code").alias("number_of_stations"),
        F.max("Distance").alias("total_distance_km"),
        F.count(F.lit(1)).alias("schedule_rows"),
        F.countDistinct("Route_Number").alias("route_count")
    )
)

(
    train_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_train_table)
)

# COMMAND ----------
# Station-level Gold aggregation.
station_summary = (
    silver_df
    .groupBy("Station_Code", "Station_Name")
    .agg(
        F.countDistinct("Train_No").alias("distinct_train_count"),
        F.count(F.lit(1)).alias("schedule_stop_records"),
        F.max("Distance").alias("max_recorded_cumulative_distance_km")
    )
)

(
    station_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(gold_station_table)
)

print(f"Gold tables created: {gold_train_table}, {gold_station_table}")
display(spark.table(gold_train_table).orderBy(F.desc("total_distance_km")).limit(20))
display(spark.table(gold_station_table).orderBy(F.desc("distinct_train_count")).limit(20))

# COMMAND ----------
# Data-quality checks after transformation.
quality_summary = silver_df.agg(
    F.count("*").alias("silver_rows"),
    F.countDistinct("Train_No").alias("distinct_trains"),
    F.sum(F.col("Train_No").isNull().cast("int")).alias("null_train_numbers"),
    F.sum(F.col("Station_Code").isNull().cast("int")).alias("null_station_codes"),
    F.sum(F.col("Distance").isNull().cast("int")).alias("null_distances")
)
display(quality_summary)

# COMMAND ----------
# Optional SQL checks
# MAGIC %sql
# MAGIC SELECT Train_No, number_of_stations, total_distance_km
# MAGIC FROM yashcatalog.gold.train_summary
# MAGIC ORDER BY total_distance_km DESC
# MAGIC LIMIT 20;
