# Databricks notebook source
import json
from pyspark.sql import Window
from pyspark.sql import functions as F

SILVER_TABLE = "workspace.default.silver_ike"
GOLD_DAILY = "workspace.default.gold_ike_daily"
GOLD_ASSETS = "workspace.default.gold_ike_assets"

silver = spark.table(SILVER_TABLE)

# 1. Portfolio daily valuation & log returns
w_day = Window.orderBy("trade_date")
daily = (
    silver.groupBy("trade_date")
    .agg(
        F.count("*").alias("instruments"),
        F.sum(F.col("is_carried_forward").cast("int")).alias("carried_forward"),
        F.round(F.sum("value_pln"), 2).alias("total_value_pln"),
    )
    .withColumn("prev_val", F.lag("total_value_pln").over(w_day))
    .withColumn("daily_log_return", F.round(F.log(F.col("total_value_pln") / F.col("prev_val")), 6))
    .drop("prev_val")
    .orderBy("trade_date")
)
daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_DAILY)

# 2. Per-asset weight & annualized volatility
w_asset = Window.partitionBy("ticker").orderBy("trade_date")
w_all = Window.partitionBy()
assets = (
    silver.withColumn("prev_price", F.lag("price_pln").over(w_asset))
    .withColumn("asset_log_ret", F.log(F.col("price_pln") / F.col("prev_price")))
    .groupBy("ticker", "name", "currency")
    .agg(
        F.count("*").alias("days"),
        F.sum(F.col("is_carried_forward").cast("int")).alias("carried_days"),
        F.round(F.max_by("value_pln", "trade_date"), 2).alias("latest_value_pln"),
        F.round(F.stddev_samp("asset_log_ret") * F.sqrt(F.lit(252.0)) * 100.0, 2).alias("ann_vol_pct"),
    )
    .withColumn("weight_pct", F.round(F.col("latest_value_pln") / F.sum("latest_value_pln").over(w_all) * 100.0, 2))
    .orderBy(F.col("latest_value_pln").desc())
)
assets.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_ASSETS)

# 3. Delta Lake history & Time Travel check
history_rows = [
    {"version": r["version"], "timestamp": str(r["timestamp"]), "operation": r["operation"]}
    for r in spark.sql(f"DESCRIBE HISTORY {SILVER_TABLE}")
    .select("version", "timestamp", "operation")
    .orderBy("version")
    .limit(5)
    .collect()
]
v0_count = spark.sql(f"SELECT COUNT(*) AS c FROM {SILVER_TABLE} VERSION AS OF 0").first()["c"]

payload = {
    "gold_ike_daily": [r.asDict() for r in daily.collect()],
    "gold_ike_assets": [r.asDict() for r in assets.collect()],
    "silver_history": history_rows,
    "time_travel_v0_count": int(v0_count),
}
dbutils.notebook.exit(json.dumps(payload))
