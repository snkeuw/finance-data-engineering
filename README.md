# My Portfolio Tracker&Analytics (Data Engineering)

This is a small project I made to level up my skills in data engineering tools. This includes Apache Kafka, Docker, Microsoft Azure, Databricks, AWS, Snowflake. It's based on my real life retirement account portfolio.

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

<img width="2560" height="1142" alt="c61be4f81dbd0e8b85f39714e6fdcbe0" src="https://github.com/user-attachments/assets/30bd7fd9-34fb-4580-92e9-758d6015a7ac" />

