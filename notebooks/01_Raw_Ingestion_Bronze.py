# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Raw ingestion (ADLS Gen2 → Bronze Delta)
# MAGIC
# MAGIC **Purpose:** Read the train-schedule CSV delivered to ADLS Gen2 by Azure Data Factory and persist it as a Bronze Delta table in `yashcatalog`.
# MAGIC
# MAGIC **Before running:** Set `source_file_path` to the actual ADLS Gen2 `abfss://` file path used in your workspace. Do not put storage keys or passwords in this notebook.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------
# Configuration — replace the example path with the actual ADLS Gen2 path.
catalog_name = "yashcatalog"
bronze_schema = "bronze"
source_file_path = "abfss://<container>@<storage-account>.dfs.core.windows.net/<folder>/Dataset1_raw.csv"

# COMMAND ----------
# Create the catalog schemas if they do not already exist.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.{bronze_schema}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.silver")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.gold")

# COMMAND ----------
# Read source data from ADLS Gen2.
# inferSchema is enabled for this starter version; review the inferred schema before production use.
raw_df = (
    spark.read
         .option("header", True)
         .option("inferSchema", True)
         .option("mode", "PERMISSIVE")
         .csv(source_file_path)
)

display(raw_df.limit(20))

# COMMAND ----------
# Inspect structure, record count, nulls and duplicate rows.
print(f"Raw record count: {raw_df.count():,}")
raw_df.printSchema()

null_report = raw_df.select([
    F.count(F.when(F.col(c).isNull(), c)).alias(c)
    for c in raw_df.columns
])
display(null_report)

duplicate_count = raw_df.count() - raw_df.dropDuplicates().count()
print(f"Exact duplicate rows: {duplicate_count:,}")

# COMMAND ----------
# Persist the raw dataframe as a Delta Bronze table.
# Bronze retains the source columns and values; cleaning is handled in the next notebook.
bronze_table = f"{catalog_name}.{bronze_schema}.train_schedule_raw"

(
    raw_df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(bronze_table)
)

print(f"Bronze table created: {bronze_table}")
display(spark.table(bronze_table).limit(20))

# COMMAND ----------
# Optional SQL validation
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS bronze_record_count
# MAGIC FROM yashcatalog.bronze.train_schedule_raw;
