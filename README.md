# equity-de-lab — Multi-Cloud Data Engineering & Portfolio Risk Lab ($0)

A compact, hands-on Data Engineering project built on real market data for a multi-currency, multi-exchange ETF portfolio (Xetra / LSE / GPW + FX to PLN). Built entirely on **free tiers ($0)**.

## Architecture

```mermaid
flowchart LR
    YF["Market Data\n(Yahoo Finance: GPW / Xetra / LSE / FX)"]

    subgraph M1["Module 1: Streaming (Docker)"]
        K["Apache Kafka (KRaft)\ntopic: ike_ticks (3 partitions)"]
        C1["consumer_alerts.py\n(ike-alerts-group)"]
        C2["consumer_archiver.py\n(ike-archiver-group -> Parquet)"]
    end

    subgraph M2["Module 2: Orchestration (Docker)"]
        AF["Apache Airflow 2.10\nDAG: ike_eod_pipeline\n(@task.short_circuit + Backfill)"]
    end

    subgraph M3["Module 3: Lakehouse (Azure + Databricks)"]
        ADLS["Azure ADLS Gen2\n(Hierarchical Namespace)"]
        DBX["Databricks Free Edition\nPySpark + Delta Lake\nBronze -> Silver -> Gold + AI/BI Dashboard"]
    end

    subgraph M4["Module 4: Cloud DWH (AWS + Snowflake)"]
        S3["AWS S3 + Least-Privilege IAM"]
        SF["Snowflake\nExternal Stage -> COPY INTO -> Risk SQL\n(Zero-Copy Clone + UNDROP)"]
    end

    YF -->|"5m intraday"| K
    K --> C1
    K --> C2
    YF -->|"Daily EOD"| AF
    AF --> ADLS
    AF --> DBX
    AF --> S3 --> SF
```

## Key Engineering Highlights

- **Real-world messy data:** 3 exchanges (GPW, Xetra, LSE) with different trading holidays (e.g., Dec 24 half-day on LSE while GPW/Xetra closed) and 3 currencies (PLN, EUR, USD).
- **Apache Kafka (`01_kafka/`):** KRaft single-node broker + Kafka UI, key-based partitioning by ticker, two independent consumer groups, and manual offset commits after Parquet writes (at-least-once).
- **Apache Airflow (`02_airflow/`):** TaskFlow API DAG with quality checks, holiday/weekend `@task.short_circuit`, idempotent Hive-partitioned Parquet output (`date=YYYY-MM-DD/`), and multi-day backfill.
- **Azure ADLS Gen2 + Databricks (`03_azure_databricks/`):** Raw landing in ADLS Gen2; PySpark + Delta Lake Medallion pipeline (`Bronze -> Silver -> Gold`) in Unity Catalog with calendar grid `forward-fill`, idempotent `MERGE INTO`, Delta Time Travel (`DESCRIBE HISTORY` / `VERSION AS OF 0`), and a published **AI/BI Dashboard**.
- **AWS S3 + Snowflake (`04_aws_snowflake/`):** Least-privilege IAM policy (`ike-s3-only`), 2-table star model (`MARKET_PRICES_EOD` + `PORTFOLIO_POSITIONS`), `COPY INTO` deduplication check, analytical SQL (1Y VaR 95%/99%, CVaR, Max Drawdown, Risk Contribution, FX volatility decomposition, red-day correlations), Zero-Copy Cloning, and `DROP -> UNDROP TABLE`.

## Privacy & Setup

Private holdings stay local in `portfolio.yaml` (gitignored). Copy `portfolio.example.yaml` to `portfolio.yaml` and `.env.example` to `.env` to run with your own positions and free cloud accounts.

```powershell
# 1) Create venv and install dependencies
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# 2) Refresh 1Y risk metrics & Databricks AI/BI Dashboard after updating portfolio.yaml
.\.venv\Scripts\python.exe refresh_ike.py

# 3) Local streaming (Module 1) & orchestration (Module 2)
docker compose -f 01_kafka\docker-compose.yml up -d
docker compose -f 02_airflow\docker-compose.yml up -d

# 4) Optional cloud runs (Modules 3a & 4)
.\.venv\Scripts\python.exe 03_azure_databricks\azure_upload.py
.\.venv\Scripts\python.exe 04_aws_snowflake\s3_upload.py
.\.venv\Scripts\python.exe 04_aws_snowflake\snowflake_run.py
```

> **Note:** Not financial advice — built for Data Engineering, Cloud, and quantitative risk learning.
