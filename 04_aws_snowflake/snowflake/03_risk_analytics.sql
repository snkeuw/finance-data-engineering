USE WAREHOUSE IKE_WH;
USE DATABASE IKE_LAB;
USE SCHEMA PUBLIC;

-- Align exchange calendars (GPW vs Xetra vs LSE) using IGNORE NULLS forward-fill
CREATE OR REPLACE VIEW V_IKE_SILVER AS
WITH dates AS (
  SELECT DISTINCT trade_date FROM MARKET_PRICES_EOD
),
grid AS (
  SELECT d.trade_date, p.ticker, p.name, p.currency, p.qty
  FROM dates d
  CROSS JOIN PORTFOLIO_POSITIONS p
),
joined AS (
  SELECT
    g.trade_date,
    g.ticker,
    g.name,
    g.currency,
    g.qty,
    m.close_native,
    m.fx_to_pln,
    m.price_pln,
    IFF(m.price_pln IS NULL, TRUE, FALSE) AS is_carried_forward
  FROM grid g
  LEFT JOIN MARKET_PRICES_EOD m
    ON g.trade_date = m.trade_date AND g.ticker = m.ticker
)
SELECT
  trade_date,
  ticker,
  name,
  currency,
  qty,
  is_carried_forward,
  LAST_VALUE(close_native IGNORE NULLS) OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS close_native,
  LAST_VALUE(fx_to_pln IGNORE NULLS)    OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS fx_to_pln,
  LAST_VALUE(price_pln IGNORE NULLS)    OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS price_pln,
  LAST_VALUE(price_pln IGNORE NULLS)    OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) * qty AS value_pln
FROM joined;

-- 1) PORTFOLIO RISK SUMMARY (1Y Historical Simulation on Current Holdings)
WITH daily AS (
  SELECT trade_date, SUM(value_pln) AS total_pln
  FROM V_IKE_SILVER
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
    PERCENTILE_CONT(0.05) WITHIN GROUP (ORDER BY port_ret) AS var_95_pct,
    PERCENTILE_CONT(0.01) WITHIN GROUP (ORDER BY port_ret) AS var_99_pct
  FROM rets
  WHERE port_ret IS NOT NULL
),
latest AS (
  SELECT total_pln AS latest_value_pln FROM daily ORDER BY trade_date DESC LIMIT 1
)
SELECT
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
GROUP BY l.latest_value_pln;

-- 2) CAPITAL WEIGHT vs RISK CONTRIBUTION + FX DECOMPOSITION + ASSET MAX DRAWDOWN
WITH asset_series AS (
  SELECT
    trade_date,
    ticker,
    currency,
    value_pln,
    (price_pln / LAG(price_pln) OVER (PARTITION BY ticker ORDER BY trade_date)) - 1 AS pln_ret,
    (close_native / LAG(close_native) OVER (PARTITION BY ticker ORDER BY trade_date)) - 1 AS native_ret,
    (fx_to_pln / LAG(fx_to_pln) OVER (PARTITION BY ticker ORDER BY trade_date)) - 1 AS fx_ret,
    price_pln / MAX(price_pln) OVER (PARTITION BY ticker ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) - 1 AS asset_dd
  FROM V_IKE_SILVER
),
latest_weights AS (
  SELECT
    ticker,
    value_pln / SUM(value_pln) OVER () AS w_i
  FROM V_IKE_SILVER
  WHERE trade_date = (SELECT MAX(trade_date) FROM V_IKE_SILVER)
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
  a.currency,
  ROUND(MAX(w.w_i) * 100, 2) AS weight_pct,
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
GROUP BY a.ticker, a.currency
ORDER BY risk_contrib_pct DESC;

-- 3) CORRELATION MATRIX vs MSCI WORLD (EUNL.DE) & GOLD (PPFB.DE)
WITH r AS (
  SELECT
    trade_date,
    ticker,
    (price_pln / LAG(price_pln) OVER (PARTITION BY ticker ORDER BY trade_date)) - 1 AS ret
  FROM V_IKE_SILVER
),
piv AS (
  SELECT
    a.trade_date,
    a.ticker,
    a.ret,
    m.ret AS msci_ret,
    g.ret AS gold_ret
  FROM r a
  LEFT JOIN r m ON a.trade_date = m.trade_date AND m.ticker = 'EUNL.DE'
  LEFT JOIN r g ON a.trade_date = g.trade_date AND g.ticker = 'PPFB.DE'
  WHERE a.ret IS NOT NULL
)
SELECT
  ticker,
  ROUND(CORR(ret, msci_ret), 2) AS corr_vs_msci_world,
  ROUND(CORR(ret, gold_ret), 2) AS corr_vs_gold,
  ROUND(CORR(IFF(msci_ret < 0, ret, NULL), IFF(msci_ret < 0, gold_ret, NULL)), 2) AS corr_vs_gold_on_red_days
FROM piv
GROUP BY ticker
ORDER BY ticker;

-- 4) ZERO-COPY CLONING & TIME TRAVEL (DROP -> UNDROP TABLE)
CREATE OR REPLACE TABLE PORTFOLIO_POSITIONS_DEV CLONE PORTFOLIO_POSITIONS;
DROP TABLE PORTFOLIO_POSITIONS_DEV;
UNDROP TABLE PORTFOLIO_POSITIONS_DEV;
SELECT 'PORTFOLIO_POSITIONS_DEV_RESTORED' AS check_name, COUNT(*) AS row_count FROM PORTFOLIO_POSITIONS_DEV;
