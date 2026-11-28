# 📈 End-to-End Stock Market Data Engineering Pipeline

A real-time data pipeline that streams live stock quotes through **Kafka**, lands them in a **MinIO** data lake, loads them into **Snowflake**, and models them with **dbt**, orchestrated by **Airflow**, visualized in a **Power BI** dashboard, and running entirely in **Docker**.

![Status](https://img.shields.io/badge/status-in%20progress-yellow)
![Kafka](https://img.shields.io/badge/Kafka-streaming-231F20?logo=apachekafka&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-orchestration-017CEE?logo=apacheairflow&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-warehouse-29B5E8?logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-transformations-FF694B?logo=dbt&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-containerized-2496ED?logo=docker&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-dashboard-F2C811?logo=powerbi&logoColor=black)

## Architecture

```
Finnhub API -> Kafka -> MinIO (raw lake) -> Snowflake -> dbt models -> Power BI
                              ^
                  Airflow orchestrates the flow
```

![Architecture diagram](architecture.svg)

## Tech stack

| Stage | Tool |
|-------|------|
| Source | Finnhub stock quote API |
| Streaming | Apache Kafka + Zookeeper (Kafdrop for monitoring) |
| Data lake | MinIO (S3-compatible) |
| Orchestration | Apache Airflow (metadata in PostgreSQL) |
| Warehouse | Snowflake |
| Transformation | dbt |
| Visualization | Power BI |
| Infrastructure | Docker Compose |

## What this demonstrates

- **Streaming ingestion:** Python producer publishing live quotes for AAPL, GOOGL, MSFT, AMZN and TSLA to a Kafka topic
- **Data lake design:** raw data landing in S3-compatible storage (MinIO)
- **Orchestration:** scheduled, monitored workflows in Airflow
- **Cloud warehousing and transformation:** Snowflake + dbt
- **Infrastructure as code:** 7-service platform (Zookeeper, Kafka, Kafdrop, MinIO, Postgres, Airflow) defined in one `docker-compose.yml`

## Progress

| Phase | Status |
|-------|--------|
| 1. Docker infrastructure (Kafka, MinIO, Postgres, Airflow) | ✅ Done |
| 2. Kafka producer streaming live quotes (935 records ingested) | ✅ Done |
| 3. Airflow DAGs: Kafka to MinIO | ✅ Done |
| 4. MinIO to Snowflake loading | ✅ Done |
| 5. dbt models, tests and docs | ✅ Done |
| 6. Power BI dashboard | 🟡 Final step |

## Dashboard

![Power BI dashboard](docs/images/dashboard.png)

Built in Power BI on top of the dbt models in Snowflake. It shows:

- **Latest price** per ticker (AAPL, GOOGL, MSFT, AMZN, TSLA)
- **Price trend** over time
- **Daily change %** versus previous close
- **Day high / low range** per ticker

> 🎥 *Optional: add a short screen recording or GIF of the dashboard here.*

## Problem solved along the way

The producer first failed with a `KafkaTimeoutError`. Kafka was advertising only its internal Docker address, which a script on the host machine can't reach. I fixed it by configuring a separate host listener (`localhost:29092`), so containers and local scripts each get a reachable address.

## Quick start

```bash
git clone https://github.com/<your-username>/<repo-name>.git
cd <repo-name>
python -m venv venv && source venv/bin/activate   # Windows: venv\Scripts\activate
pip install -r requirements.txt
docker compose up -d
python producer/producer.py
```

Add your Finnhub key to a `.env` file: `FINNHUB_API_KEY=your_key`

| Service | URL |
|---------|-----|
| Airflow | http://localhost:8080 |
| Kafdrop (Kafka UI) | http://localhost:9000 |
| MinIO | http://localhost:9001 |
