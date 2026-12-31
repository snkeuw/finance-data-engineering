# Databricks notebook source
import json

dbutils.widgets.text("deposit_pln", "500")
DEPOSIT_PLN = float(dbutils.widgets.get("deposit_pln"))
dbutils.widgets.text("save_deposit_plan", "true")
SAVE_DEPOSIT_PLAN = dbutils.widgets.get("save_deposit_plan").strip().lower() == "true"

PRICES_PATH = "/Volumes/workspace/default/raw_ike/risk_1y/market_prices_1y.parquet"
POSITIONS_PATH = "/Volumes/workspace/default/raw_ike/risk_1y/portfolio_positions.parquet"

PRICES_TBL = "workspace.default.ike_1y_prices_raw"
POS_TBL = "workspace.default.ike_1y_positions"
SILVER_TBL = "workspace.default.ike_1y_silver"
CURVE_TBL = "workspace.default.gold_ike_equity_curve"
SUMMARY_TBL = "workspace.default.gold_ike_risk_summary"
HISTORY_TBL = "workspace.default.gold_ike_risk_history"
ASSETS_TBL = "workspace.default.gold_ike_risk_assets"
DEPOSIT_TBL = "workspace.default.gold_ike_deposit_plan"
TX_TBL = "workspace.default.ike_transactions"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TX_TBL} (
  tx_id STRING,
  plan_id STRING,
  tx_date DATE,
  confirmed_at TIMESTAMP,
  ticker STRING,
  name STRING,
  qty_delta DOUBLE,
  price_pln DOUBLE,
  amount_pln DOUBLE,
  source STRING,
  note STRING
)
USING DELTA
""")

(
    spark.read.parquet(PRICES_PATH)
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(PRICES_TBL)
)

(
    spark.read.parquet(POSITIONS_PATH)
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(POS_TBL)
)

spark.sql(f"""
CREATE OR REPLACE TABLE {SILVER_TBL} AS
WITH common_start AS (
  SELECT MAX(min_d) AS start_date
  FROM (
    SELECT ticker, MIN(CAST(trade_date AS DATE)) AS min_d
    FROM {PRICES_TBL}
    GROUP BY ticker
  )
),
dates AS (
  SELECT DISTINCT CAST(trade_date AS DATE) AS trade_date
  FROM {PRICES_TBL}
),
grid AS (
  SELECT d.trade_date, p.ticker, p.name, p.currency, p.qty, p.target_weight_pct
  FROM dates d
  CROSS JOIN {POS_TBL} p
),
joined AS (
  SELECT
    g.trade_date,
    g.ticker,
    g.name,
    g.currency,
    g.qty,
    g.target_weight_pct,
    m.close_native,
    m.fx_to_pln,
    m.price_pln,
    (m.price_pln IS NULL) AS is_carried_forward
  FROM grid g
  LEFT JOIN {PRICES_TBL} m
    ON g.trade_date = CAST(m.trade_date AS DATE) AND g.ticker = m.ticker
),
filled AS (
  SELECT
    trade_date,
    ticker,
    name,
    currency,
    qty,
    target_weight_pct,
    is_carried_forward,
    LAST(close_native, true) OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS close_native,
    LAST(fx_to_pln, true)    OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS fx_to_pln,
    LAST(price_pln, true)    OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS price_pln,
    LAST(price_pln, true)    OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) * qty AS value_pln
  FROM joined
)
SELECT f.*
FROM filled f
CROSS JOIN common_start cs
WHERE f.trade_date >= cs.start_date
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {CURVE_TBL} AS
WITH daily AS (
  SELECT trade_date, SUM(value_pln) AS total_pln
  FROM {SILVER_TBL}
  GROUP BY trade_date
)
SELECT
  trade_date,
  ROUND(total_pln, 2) AS total_value_pln,
  ROUND((total_pln / MAX(total_pln) OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) - 1) * 100, 2) AS drawdown_pct,
  ROUND(((total_pln / LAG(total_pln) OVER (ORDER BY trade_date)) - 1) * 100, 2) AS daily_ret_pct
FROM daily
ORDER BY trade_date
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {SUMMARY_TBL} AS
WITH daily AS (
  SELECT trade_date, SUM(value_pln) AS total_pln
  FROM {SILVER_TBL}
  GROUP BY trade_date
),
rets AS (
  SELECT
    trade_date,
    total_pln,
    (total_pln / LAG(total_pln) OVER (ORDER BY trade_date)) - 1 AS port_ret,
    total_pln / MAX(total_pln) OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) - 1 AS drawdown
  FROM daily
),
pcts AS (
  SELECT
    PERCENTILE(port_ret, 0.05) AS var_95_pct,
    PERCENTILE(port_ret, 0.01) AS var_99_pct
  FROM rets
  WHERE port_ret IS NOT NULL
),
latest AS (
  SELECT trade_date AS as_of_date, total_pln AS latest_value_pln
  FROM daily
  ORDER BY trade_date DESC
  LIMIT 1
)
SELECT
  l.as_of_date,
  COUNT(r.port_ret) AS trading_days,
  ROUND(l.latest_value_pln, 2) AS latest_value_pln,
  ROUND(AVG(r.port_ret) * 252 * 100, 2) AS ann_return_pct,
  ROUND(STDDEV_SAMP(r.port_ret) * SQRT(252) * 100, 2) AS ann_vol_pct,
  ROUND((AVG(r.port_ret) * 252) / NULLIF(STDDEV_SAMP(r.port_ret) * SQRT(252), 0), 2) AS sharpe_rf0,
  ROUND(MIN(r.drawdown) * 100, 2) AS max_drawdown_pct,
  ROUND(MAX(p.var_95_pct) * 100, 2) AS var_95_1d_pct,
  ROUND(MAX(p.var_95_pct) * l.latest_value_pln, 2) AS var_95_1d_pln,
  ROUND(MAX(p.var_99_pct) * 100, 2) AS var_99_1d_pct,
  ROUND(MAX(p.var_99_pct) * l.latest_value_pln, 2) AS var_99_1d_pln,
  ROUND(AVG(CASE WHEN r.port_ret <= p.var_95_pct THEN r.port_ret END) * l.latest_value_pln, 2) AS cvar_95_1d_pln
FROM rets r
CROSS JOIN pcts p
CROSS JOIN latest l
GROUP BY l.as_of_date, l.latest_value_pln
""")

# Append/upsert daily risk snapshot into Delta history table (idempotent per as_of_date)
if not spark.catalog.tableExists(HISTORY_TBL):
    spark.sql(f"""
        CREATE TABLE {HISTORY_TBL} AS
        SELECT *, CURRENT_TIMESTAMP() AS refreshed_at
        FROM {SUMMARY_TBL}
    """)
else:
    spark.sql(f"""
        MERGE INTO {HISTORY_TBL} AS t
        USING (SELECT *, CURRENT_TIMESTAMP() AS refreshed_at FROM {SUMMARY_TBL}) AS s
        ON t.as_of_date = s.as_of_date
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

spark.sql(f"""
CREATE OR REPLACE TABLE {ASSETS_TBL} AS
WITH asset_series AS (
  SELECT
    trade_date,
    ticker,
    name,
    currency,
    target_weight_pct,
    value_pln,
    (price_pln / LAG(price_pln) OVER (PARTITION BY ticker ORDER BY trade_date)) - 1 AS pln_ret,
    (close_native / LAG(close_native) OVER (PARTITION BY ticker ORDER BY trade_date)) - 1 AS native_ret,
    (fx_to_pln / LAG(fx_to_pln) OVER (PARTITION BY ticker ORDER BY trade_date)) - 1 AS fx_ret,
    price_pln / MAX(price_pln) OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) - 1 AS asset_dd
  FROM {SILVER_TBL}
),
latest_weights AS (
  SELECT
    ticker,
    value_pln AS latest_value_pln,
    SUM(value_pln) OVER () AS total_latest_pln,
    value_pln / SUM(value_pln) OVER () AS w_i
  FROM {SILVER_TBL}
  WHERE trade_date = (SELECT MAX(trade_date) FROM {SILVER_TBL})
),
port_const_w AS (
  SELECT
    a.trade_date,
    SUM(w.w_i * a.pln_ret) AS port_ret
  FROM asset_series a
  JOIN latest_weights w ON a.ticker = w.ticker
  WHERE a.pln_ret IS NOT NULL
  GROUP BY a.trade_date
),
port_var AS (
  SELECT VAR_SAMP(port_ret) AS pv FROM port_const_w
)
SELECT
  a.ticker,
  a.name,
  a.currency,
  ROUND(MAX(w.latest_value_pln), 2) AS latest_value_pln,
  ROUND(MAX(w.w_i) * 100, 2) AS weight_pct,
  ROUND(MAX(a.target_weight_pct), 2) AS target_weight_pct,
  ROUND(MAX(w.w_i) * 100 - MAX(a.target_weight_pct), 2) AS diff_vs_target_pct,
  ROUND((MAX(a.target_weight_pct) / 100.0 - MAX(w.w_i)) * MAX(w.total_latest_pln), 2) AS rebalance_gap_pln,
  ROUND(MAX(w.w_i) * COVAR_SAMP(a.pln_ret, p.port_ret) / NULLIF(MAX(pv.pv), 0) * 100, 2) AS risk_contrib_pct,
  ROUND(STDDEV_SAMP(a.pln_ret) * SQRT(252) * 100, 2) AS pln_vol_pct,
  ROUND(STDDEV_SAMP(a.native_ret) * SQRT(252) * 100, 2) AS native_vol_pct,
  ROUND(STDDEV_SAMP(a.fx_ret) * SQRT(252) * 100, 2) AS fx_vol_pct,
  ROUND(CORR(a.pln_ret, p.port_ret), 2) AS corr_with_port,
  ROUND(MIN(a.asset_dd) * 100, 2) AS asset_max_dd_pct
FROM asset_series a
JOIN latest_weights w ON a.ticker = w.ticker
JOIN port_const_w p ON a.trade_date = p.trade_date
CROSS JOIN port_var pv
WHERE a.pln_ret IS NOT NULL
GROUP BY a.ticker, a.name, a.currency
ORDER BY risk_contrib_pct DESC
""")

# Buy-only deposit split (no selling): allocates DEPOSIT_PLN proportionally to post-deposit shortfalls
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW v_deposit_plan AS
WITH plan_meta AS (
  SELECT
    as_of_date,
    CONCAT(CAST(as_of_date AS STRING), '_', DATE_FORMAT(CURRENT_TIMESTAMP(), 'HHmmss')) AS plan_id,
    CURRENT_TIMESTAMP() AS plan_created_at
  FROM {SUMMARY_TBL}
  LIMIT 1
),
latest_pos AS (
  SELECT
    ticker,
    name,
    currency,
    price_pln AS latest_price_pln,
    value_pln AS latest_value_pln,
    target_weight_pct,
    SUM(value_pln) OVER () AS current_total_pln
  FROM {SILVER_TBL}
  WHERE trade_date = (SELECT MAX(trade_date) FROM {SILVER_TBL})
),
shortfalls AS (
  SELECT
    *,
    GREATEST(0.0, (target_weight_pct / 100.0) * (current_total_pln + {DEPOSIT_PLN}) - latest_value_pln) AS raw_shortfall_pln
  FROM latest_pos
),
totals AS (
  SELECT SUM(raw_shortfall_pln) AS total_shortfall_pln FROM shortfalls
),
allocated AS (
  SELECT
    s.ticker,
    s.name,
    s.currency,
    ROUND(s.latest_price_pln, 2) AS latest_price_pln,
    ROUND(s.latest_value_pln / s.current_total_pln * 100, 2) AS current_weight_pct,
    ROUND(s.target_weight_pct, 2) AS target_weight_pct,
    CASE
      WHEN t.total_shortfall_pln > 0 THEN ROUND({DEPOSIT_PLN} * s.raw_shortfall_pln / t.total_shortfall_pln, 2)
      ELSE ROUND({DEPOSIT_PLN} * s.target_weight_pct / 100.0, 2)
    END AS buy_pln,
    s.latest_value_pln,
    s.current_total_pln
  FROM shortfalls s
  CROSS JOIN totals t
)
SELECT
  pm.plan_id,
  pm.plan_created_at,
  pm.as_of_date,
  {DEPOSIT_PLN} AS deposit_pln,
  a.ticker,
  a.name,
  a.currency,
  a.latest_price_pln,
  a.current_weight_pct,
  a.target_weight_pct,
  a.buy_pln,
  ROUND(a.buy_pln / NULLIF(a.latest_price_pln, 0), 4) AS est_qty_to_buy,
  ROUND((a.latest_value_pln + a.buy_pln) / (a.current_total_pln + {DEPOSIT_PLN}) * 100, 2) AS new_weight_pct
FROM allocated a
CROSS JOIN plan_meta pm
ORDER BY a.buy_pln DESC, a.ticker
""")

has_plan_id = spark.catalog.tableExists(DEPOSIT_TBL) and ("plan_id" in spark.table(DEPOSIT_TBL).columns)
should_save_plan = SAVE_DEPOSIT_PLAN or not has_plan_id
if should_save_plan:
    spark.sql(f"CREATE OR REPLACE TABLE {DEPOSIT_TBL} AS SELECT * FROM v_deposit_plan")
    deposit_plan_rows = [r.asDict() for r in spark.table(DEPOSIT_TBL).collect()]
else:
    deposit_plan_rows = [r.asDict() for r in spark.table("v_deposit_plan").collect()]

payload = {
    "deposit_pln": DEPOSIT_PLN,
    "deposit_plan_saved": bool(should_save_plan),
    "summary": [r.asDict() for r in spark.table(SUMMARY_TBL).collect()],
    "assets": [r.asDict() for r in spark.table(ASSETS_TBL).collect()],
    "deposit_plan": deposit_plan_rows,
    "history_rows": int(spark.table(HISTORY_TBL).count()),
    "tx_rows": int(spark.table(TX_TBL).count()),
}
dbutils.notebook.exit(json.dumps(payload, default=str))
