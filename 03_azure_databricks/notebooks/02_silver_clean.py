# Databricks notebook source
import json
from pyspark.sql import Window
from pyspark.sql import functions as F

BRONZE_TABLE = "workspace.default.bronze_ike"
SILVER_TABLE = "workspace.default.silver_ike"

bronze = spark.table(BRONZE_TABLE)

# Deduplicate in case the same partition was ingested multiple times
w_dedup = Window.partitionBy("trade_date", "ticker").orderBy(F.col("ingested_at").desc())
dedup = (
    bronze.withColumn("_rn", F.row_number().over(w_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# Build complete calendar grid: every trading date x every portfolio instrument
dates = dedup.select("trade_date").distinct()
assets = dedup.select("ticker", "name", "currency", "qty").dropDuplicates(["ticker"])
grid = dates.crossJoin(assets)

prices = dedup.select("trade_date", "ticker", "close", "fx_to_pln", "price_pln", "value_pln")
joined = grid.join(prices, on=["trade_date", "ticker"], how="left")

# Mark gaps caused by local exchange holidays (e.g. GPW/Xetra closed on Dec 24 while LSE open)
w_ffill = Window.partitionBy("ticker").orderBy("trade_date").rowsBetween(Window.unboundedPreceding, 0)

silver = (
    joined.withColumn("is_carried_forward", F.col("close").isNull())
    .withColumn("close", F.last("close", ignorenulls=True).over(w_ffill))
    .withColumn("fx_to_pln", F.last("fx_to_pln", ignorenulls=True).over(w_ffill))
    .withColumn("price_pln", F.last("price_pln", ignorenulls=True).over(w_ffill))
    .withColumn("value_pln", F.last("value_pln", ignorenulls=True).over(w_ffill))
    .withColumn("updated_at", F.current_timestamp())
)

if spark.catalog.tableExists(SILVER_TABLE):
    silver.createOrReplaceTempView("silver_updates")
    spark.sql(f"""
        MERGE INTO {SILVER_TABLE} AS t
        USING silver_updates AS s
        ON t.trade_date = s.trade_date AND t.ticker = s.ticker
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
else:
    silver.write.format("delta").saveAsTable(SILVER_TABLE)

total_rows = spark.table(SILVER_TABLE).count()
carried_rows = spark.table(SILVER_TABLE).filter(F.col("is_carried_forward")).count()
print(f"Silver table {SILVER_TABLE}: {total_rows} rows ({carried_rows} carried forward)")
dbutils.notebook.exit(json.dumps({"silver_rows": total_rows, "carried_forward_rows": carried_rows}))
