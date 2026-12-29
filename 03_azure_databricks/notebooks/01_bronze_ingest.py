# Databricks notebook source
import json
from pyspark.sql import functions as F

RAW_PATH = "/Volumes/workspace/default/raw_ike/eod"
BRONZE_TABLE = "workspace.default.bronze_ike"

df = spark.read.parquet(RAW_PATH)
if "date" in df.columns:
    df = df.drop("date")

df = df.withColumn("ingested_at", F.current_timestamp())

(
    df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(BRONZE_TABLE)
)

count = spark.table(BRONZE_TABLE).count()
print(f"Bronze table {BRONZE_TABLE}: {count} rows")
dbutils.notebook.exit(json.dumps({"bronze_rows": count}))
