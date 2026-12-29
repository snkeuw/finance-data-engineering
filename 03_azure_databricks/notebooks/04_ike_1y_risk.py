# Databricks notebook source
import json

PRICES_PATH = "/Volumes/workspace/default/raw_ike/risk_1y/market_prices_1y.parquet"
POSITIONS_PATH = "/Volumes/workspace/default/raw_ike/risk_1y/portfolio_positions.parquet"

PRICES_TBL = "workspace.default.ike_1y_prices_raw"
POS_TBL = "workspace.default.ike_1y_positions"
SILVER_TBL = "workspace.default.ike_1y_silver"
CURVE_TBL = "workspace.default.gold_ike_equity_curve"
SUMMARY_TBL = "workspace.default.gold_ike_risk_summary"
ASSETS_TBL = "workspace.default.gold_ike_risk_assets"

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
WITH dates AS (
  SELECT DISTINCT CAST(trade_date AS DATE) AS trade_date FROM {PRICES_TBL}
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
)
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

payload = {
    "summary": [r.asDict() for r in spark.table(SUMMARY_TBL).collect()],
    "assets": [r.asDict() for r in spark.table(ASSETS_TBL).collect()],
}
dbutils.notebook.exit(json.dumps(payload, default=str))
