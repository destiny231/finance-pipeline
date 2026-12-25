# Databricks notebook source
from pyspark.sql import functions as F

SOURCE = "/Volumes/workspace/finance/raw/prices/"
CHECKPOINT = "/Volumes/workspace/finance/raw/_checkpoints/bronze_prices"
TABLE = "workspace.finance.bronze_prices"

stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", CHECKPOINT)
    .load(SOURCE)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)

stream = stream.toDF(*[c.replace(" ", "_").lower() for c in stream.columns])

query = (
    stream.writeStream
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TABLE)
)
query.awaitTermination()

# COMMAND ----------

df = spark.table(TABLE)
print(df.count())
print(df.filter(F.col("_rescued_data").isNotNull()).count())
display(df.select("_source_file", "_ingested_at").distinct().limit(5))

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABLE}").select("version", "operation", "operationMetrics"))

# COMMAND ----------

SPLITS_SOURCE = "/Volumes/workspace/finance/raw/splits/"
SPLITS_CHECKPOINT = "/Volumes/workspace/finance/raw/_checkpoints/bronze_splits"
SPLITS_TABLE = "workspace.finance.bronze_splits"

(
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", SPLITS_CHECKPOINT)
    .load(SPLITS_SOURCE)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", SPLITS_CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(SPLITS_TABLE)
    .awaitTermination()
)

print(spark.table(SPLITS_TABLE).count())