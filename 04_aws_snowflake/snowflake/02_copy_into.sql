USE WAREHOUSE IKE_WH;
USE DATABASE IKE_LAB;
USE SCHEMA PUBLIC;

-- Clean 2-table star model: market data separate from portfolio holdings
CREATE OR REPLACE TABLE MARKET_PRICES_EOD (
  trade_date   DATE,
  ticker       VARCHAR,
  currency     VARCHAR,
  close_native FLOAT,
  fx_to_pln    FLOAT,
  price_pln    FLOAT
);

CREATE OR REPLACE TABLE PORTFOLIO_POSITIONS (
  ticker   VARCHAR,
  name     VARCHAR,
  currency VARCHAR,
  qty      FLOAT
);

-- First COPY INTO: loads both Parquet files from S3
COPY INTO MARKET_PRICES_EOD
  FROM @S3_IKE_STAGE/market_prices_1y.parquet
  FILE_FORMAT = (FORMAT_NAME = PARQUET_FMT)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

COPY INTO PORTFOLIO_POSITIONS
  FROM @S3_IKE_STAGE/portfolio_positions.parquet
  FILE_FORMAT = (FORMAT_NAME = PARQUET_FMT)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- Second COPY INTO (without FORCE=TRUE): demonstrates built-in deduplication (0 files processed)
COPY INTO MARKET_PRICES_EOD
  FROM @S3_IKE_STAGE/market_prices_1y.parquet
  FILE_FORMAT = (FORMAT_NAME = PARQUET_FMT)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

SELECT 'MARKET_PRICES_EOD' AS table_name, COUNT(*) AS row_count FROM MARKET_PRICES_EOD
UNION ALL
SELECT 'PORTFOLIO_POSITIONS', COUNT(*) FROM PORTFOLIO_POSITIONS;
