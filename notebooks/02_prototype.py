# Databricks notebook source
from pyspark.sql import functions as F

RAW_PATH = "/Volumes/workspace/finance/raw/prices/"

raw = (
    spark.read.parquet(RAW_PATH)
    .select("*", F.col("_metadata.file_path").alias("source_file"))
)
raw.printSchema()

# COMMAND ----------

raw.count()

# COMMAND ----------

ticker = F.regexp_extract(F.col("source_file"), r"/([^/]+)\.parquet$", 1)

with_ticker = raw.withColumn("ticker", ticker)

empty = with_ticker.filter(F.col("ticker") == "").count()
assert empty == 0, f"{empty} rows have no ticker"

display(with_ticker.select("source_file", "ticker").distinct())

# COMMAND ----------

prices = with_ticker.select(
    F.col("Date").cast("date").alias("date"),
    "ticker",
    F.col("Open").alias("open"),
    F.col("High").alias("high"),
    F.col("Low").alias("low"),
    F.col("Close").alias("close"),
    F.col("Adj Close").alias("adj_close"),
    F.col("Volume").alias("volume"),
    F.col("Dividends").alias("dividends"),
    F.col("Stock Splits").alias("stock_splits"),
    "source_file",
)
prices.printSchema()
display(prices.orderBy("ticker", "date").limit(5))

# COMMAND ----------

dup_row = prices.filter((F.col("ticker") == "AAPL") & (F.col("date") == "2024-12-31"))
with_dup = prices.unionByName(dup_row)
with_dup.count()

# COMMAND ----------

from pyspark.sql import Window

w = Window.partitionBy("ticker", "date").orderBy(F.col("source_file").desc())

deduped = (
    with_dup
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn")
)
deduped.count()

# COMMAND ----------

dupes_left = deduped.groupBy("ticker", "date").count().filter(F.col("count") > 1).count()
dupes_left

# COMMAND ----------

w_time = Window.partitionBy("ticker").orderBy("date")

returns = (
    deduped
    .withColumn("prev_adj_close", F.lag("adj_close").over(w_time))
    .withColumn("daily_return", (F.col("adj_close") / F.col("prev_adj_close")) - 1)
)
display(returns.filter(F.col("ticker") == "AAPL").orderBy("date").select("date", "adj_close", "prev_adj_close", "daily_return").limit(3))

# COMMAND ----------

returns.filter(F.col("daily_return").isNull()).count()

# COMMAND ----------

summary = (
    returns
    .groupBy("ticker")
    .agg(
        F.count("*").alias("days"),
        F.min("date").alias("first_date"),
        F.max("date").alias("last_date"),
        F.round(F.avg("daily_return") * 252, 4).alias("annual_return_approx"),
        F.round(F.stddev("daily_return") * F.sqrt(F.lit(252)), 4).alias("annual_volatility"),
    )
    .orderBy(F.col("annual_volatility").desc())
)
display(summary)

# COMMAND ----------

TABLE = "workspace.finance.prices_proto"

deduped.write.format("delta").mode("overwrite").saveAsTable(TABLE)
spark.table(TABLE).count()

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABLE}"))

# COMMAND ----------

last_aapl = deduped.filter((F.col("ticker") == "AAPL") & (F.col("date") == "2024-12-31"))

changed_row = last_aapl.withColumn("close", F.col("close") + 1)
new_row = last_aapl.withColumn("date", F.date_add("date", 2))

updates = (
    changed_row.unionByName(new_row)
    .withColumn("source_file", F.lit("manual_test"))
)
updates.createOrReplaceTempView("updates")
display(updates.select("date", "ticker", "close", "source_file"))

# COMMAND ----------

version_before_merge = spark.sql(f"DESCRIBE HISTORY {TABLE} LIMIT 1").first()["version"]

merge_sql = f"""
MERGE INTO {TABLE} AS t
USING updates AS s
ON t.ticker = s.ticker AND t.date = s.date
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""
display(spark.sql(merge_sql))

# COMMAND ----------

display(spark.sql(merge_sql))
print(spark.table(TABLE).count())
print(spark.table(TABLE).groupBy("ticker", "date").count().filter(F.col("count") > 1).count())

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABLE}").select("version", "operation", "operationMetrics"))

# COMMAND ----------

spark.sql(f"RESTORE TABLE {TABLE} TO VERSION AS OF {version_before_merge}")
print(spark.table(TABLE).count())
print(spark.table(TABLE).filter(F.col("source_file") == "manual_test").count())

# COMMAND ----------

ref = spark.createDataFrame(
    [
        ("AAPL", "Apple", "Information Technology"),
        ("MSFT", "Microsoft", "Information Technology"),
        ("NVDA", "NVIDIA", "Information Technology"),
        ("GOOGL", "Alphabet", "Communication Services"),
        ("META", "Meta Platforms", "Communication Services"),
        ("DIS", "Walt Disney", "Communication Services"),
        ("AMZN", "Amazon", "Consumer Discretionary"),
        ("TSLA", "Tesla", "Consumer Discretionary"),
        ("JPM", "JPMorgan Chase", "Financials"),
        ("BAC", "Bank of America", "Financials"),
        ("GS", "Goldman Sachs", "Financials"),
        ("V", "Visa", "Financials"),
        ("MA", "Mastercard", "Financials"),
        ("JNJ", "Johnson & Johnson", "Health Care"),
        ("PFE", "Pfizer", "Health Care"),
        ("XOM", "Exxon Mobil", "Energy"),
        ("CVX", "Chevron", "Energy"),
        ("KO", "Coca-Cola", "Consumer Staples"),
        ("PEP", "PepsiCo", "Consumer Staples"),
        ("WMT", "Walmart", "Consumer Staples"),
    ],
    ["ticker", "name", "sector"],
)
ref.count()

# COMMAND ----------

enriched = returns.join(F.broadcast(ref), on="ticker", how="left")

print(enriched.count())
print(enriched.filter(F.col("sector").isNull()).count())
enriched.explain()