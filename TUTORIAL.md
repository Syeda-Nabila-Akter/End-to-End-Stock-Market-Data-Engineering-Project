# 📈 End-to-End Stock Market Data Engineering Project

> A real-time stock market data pipeline built from scratch with **Kafka, MinIO, Airflow, Snowflake and dbt**, fully containerized with **Docker**.

![Status](https://img.shields.io/badge/status-in%20progress-yellow)
![Docker](https://img.shields.io/badge/Docker-containerized-2496ED?logo=docker&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-streaming-231F20?logo=apachekafka&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-orchestration-017CEE?logo=apacheairflow&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-warehouse-29B5E8?logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-transformations-FF694B?logo=dbt&logoColor=white)

---

## 🎯 Project Overview

This project demonstrates how raw stock market data travels through a modern data stack: from ingestion, to a data lake, to a cloud warehouse, to analytics-ready models.

I am building it as a hands-on learning project, and this repository documents **every step as I build it**, so anyone new to data engineering can follow along and reproduce it.

**What this project demonstrates**

- Streaming ingestion with Apache Kafka
- Raw data storage in an S3-compatible data lake (MinIO)
- Workflow orchestration and scheduling with Apache Airflow
- Loading and warehousing data in Snowflake
- SQL transformations, testing and documentation with dbt
- Running a multi-service platform locally with Docker Compose

---

## 🏗️ Architecture

```
┌────────────┐    ┌─────────┐    ┌──────────────┐    ┌────────────┐    ┌───────────┐
│ Stock Data │ -> │  Kafka  │ -> │ MinIO (raw   │ -> │ Snowflake  │ -> │ dbt models│
│   Source   │    │ (stream)│    │  data lake)  │    │ (warehouse)│    │ (analytics)│
└────────────┘    └─────────┘    └──────────────┘    └────────────┘    └───────────┘
                                          ▲
                              Apache Airflow orchestrates the flow
```

> 📸 *Add your architecture diagram image here:* `![Architecture](docs/images/architecture.png)`

## 🧰 Tech Stack

| Layer | Tool | Purpose |
|-------|------|---------|
| Containerization | Docker, Docker Compose | Run every service in isolated containers |
| Streaming | Zookeeper + Kafka | Real-time message broker |
| Monitoring | Kafdrop | Web UI to inspect Kafka topics |
| Data lake | MinIO | S3-compatible raw data storage |
| Metadata DB | PostgreSQL | Backend database for Airflow |
| Orchestration | Airflow (webserver + scheduler) | Schedule and monitor pipelines |
| Warehouse | Snowflake | Cloud data warehouse |
| Transformation | dbt | Modular SQL models, tests, docs |
| Language | Python (virtual environment) | Producers and pipeline code |

---

## 🗺️ Project Roadmap

| Phase | Description | Status |
|-------|-------------|--------|
| 1 | Environment and infrastructure setup (Docker, Kafka, MinIO, Postgres, Airflow) | ✅ Done |
| 2 | Kafka producer streaming stock data | ✅ Done |
| 3 | Airflow DAGs for orchestration | ⬜ Planned |
| 4 | MinIO to Snowflake loading | ⬜ Planned |
| 5 | dbt models, tests and documentation | ⬜ Planned |
| 6 | Dashboard and final demo | ⬜ Planned |

---

## 🎬 Phase 1 Demo: Building the Infrastructure

In this phase I stood up the entire platform on my local machine with a single `docker-compose.yml`.

### What I built

- Installed **Docker Desktop** and **VS Code**
- Created an isolated **Python virtual environment**
- Wrote a `docker-compose.yml` that launches **7 services**:

| Service | Port | What it does |
|---------|------|--------------|
| Zookeeper | 2181 | Coordinates the Kafka broker |
| Kafka | 9092 | Streams stock data messages |
| Kafdrop | 9000 | Visualizes topics and messages |
| MinIO | 9001 | Data lake console |
| PostgreSQL | 5432 | Airflow metadata store |
| Airflow Webserver | 8080 | Pipeline UI |
| Airflow Scheduler | n/a | Triggers and runs DAGs |

### Project structure

```
stock-market-pipeline/
├── docker-compose.yml
├── dags/            # Airflow DAGs
├── logs/            # Airflow logs
├── plugins/         # Airflow plugins
├── producer/        # Kafka producer scripts
├── dbt/             # dbt project
├── requirements.txt
└── README.md
```

### Step-by-step walkthrough

#### Step 1: Install the prerequisites

Install [Docker Desktop](https://www.docker.com/products/docker-desktop/), [VS Code](https://code.visualstudio.com/) and Python 3.9+, then verify:

```bash
docker --version
docker compose version
python --version
```

> 💡 Open Docker Desktop and wait for *Engine running* before using any `docker` command.

#### Step 2: Create the project and virtual environment

```bash
mkdir stock-market-pipeline && cd stock-market-pipeline
mkdir dags logs plugins producer dbt
python -m venv venv
```

Activate it:

```bash
# Windows (PowerShell)
venv\Scripts\Activate.ps1

# macOS / Linux
source venv/bin/activate
```

Create a `.gitignore` so secrets and environments never reach GitHub:

```
venv/
.env
logs/
__pycache__/
```

> 📸 *Screenshot: VS Code with the project folder and `(venv)` active.*

#### Step 3: Define the services in `docker-compose.yml`

> ⚠️ This is a reference version. Image versions, ports and credentials should match your own file.

```yaml
version: "3.8"

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.4.0
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  kafdrop:
    image: obsidiandynamics/kafdrop
    container_name: kafdrop
    depends_on:
      - kafka
    ports:
      - "9000:9000"
    environment:
      KAFKA_BROKERCONNECT: kafka:29092

  minio:
    image: minio/minio
    container_name: minio
    command: server /data --console-address ":9001"
    ports:
      - "9001:9001"
      - "9002:9000"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    volumes:
      - minio_data:/data

  postgres:
    image: postgres:13
    container_name: postgres
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data

  airflow-webserver:
    image: apache/airflow:2.9.2
    container_name: airflow-webserver
    depends_on:
      - postgres
    environment: &airflow-env
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./plugins:/opt/airflow/plugins
    ports:
      - "8080:8080"
    command: webserver

  airflow-scheduler:
    image: apache/airflow:2.9.2
    container_name: airflow-scheduler
    depends_on:
      - postgres
    environment: *airflow-env
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./plugins:/opt/airflow/plugins
    command: scheduler

volumes:
  minio_data:
  postgres_data:
```

> 🔒 The default passwords above are for local learning only. Move secrets to a `.env` file for anything beyond that.

#### Step 4: Initialize Airflow (one time)

```bash
docker compose up -d postgres

docker compose run --rm airflow-webserver airflow db init

docker compose run --rm airflow-webserver airflow users create \
  --username admin --password admin \
  --firstname Admin --lastname User \
  --role Admin --email admin@example.com
```

#### Step 5: Launch the whole platform

```bash
docker compose up -d
docker compose ps
```

> 📸 *Screenshot: `docker compose ps` showing all 7 containers running.*

#### Step 6: Verify every service

| Service | URL | Login |
|---------|-----|-------|
| Airflow | http://localhost:8080 | admin / admin |
| Kafdrop | http://localhost:9000 | none |
| MinIO | http://localhost:9001 | minioadmin / minioadmin |

```bash
docker exec -it postgres psql -U airflow -d airflow -c "\dt"
```

> 📸 *Screenshots: Airflow UI, Kafdrop home, MinIO console.*

---

## 🎬 Phase 2 Demo: Streaming Stock Data into Kafka

In this phase I built a **Python Kafka producer** that pulls live stock quotes and publishes them to a Kafka topic, where I can watch the messages arrive in real time.

### What I built

- A producer script (`producer/producer.py`) that calls the **Finnhub** quote API
- Tracks five tickers: **AAPL, GOOGL, MSFT, AMZN, TSLA**
- Polls roughly every 6 seconds and publishes each quote as a JSON message to the Kafka topic **`stock-quotes`**
- Streamed a first batch of **935 records**, then verified them in Kafdrop

### Step-by-step walkthrough

#### Step 1: Install the Python dependencies

With the virtual environment active:

```bash
pip install kafka-python requests python-dotenv
pip freeze > requirements.txt
```

#### Step 2: Store your API key safely

Get a free key from [Finnhub](https://finnhub.io/) and put it in a `.env` file (already in `.gitignore`):

```
FINNHUB_API_KEY=your_key_here
```

#### Step 3: Write the producer

> ⚠️ Reference version. Replace with your actual `producer.py` if it differs.

```python
import json
import os
import time

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

API_KEY = os.getenv("FINNHUB_API_KEY")
SYMBOLS = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA"]
TOPIC = "stock-quotes"

producer = KafkaProducer(
    bootstrap_servers="localhost:29092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def fetch_quote(symbol):
    url = "https://finnhub.io/api/v1/quote"
    response = requests.get(url, params={"symbol": symbol, "token": API_KEY}, timeout=10)
    response.raise_for_status()
    data = response.json()
    data["symbol"] = symbol
    data["fetched_at"] = int(time.time())
    return data


while True:
    for symbol in SYMBOLS:
        try:
            quote = fetch_quote(symbol)
            producer.send(TOPIC, value=quote)
            print(f"Sent {symbol}: {quote['c']}")
        except Exception as e:
            print(f"Error for {symbol}: {e}")
    producer.flush()
    time.sleep(6)
```

#### Step 4: Run it

```bash
python producer/producer.py
```

You should see a line like `Sent AAPL: 189.84` for each ticker on every cycle.

#### Step 5: Verify in Kafdrop

Open http://localhost:9000, click the **`stock-quotes`** topic, then **View Messages**. You should see JSON quotes arriving with fields like current price (`c`), high (`h`), low (`l`), open (`o`) and previous close (`pc`).

> 📸 *Screenshots: producer terminal output, and the `stock-quotes` topic in Kafdrop showing 935 messages.*

### Sample message

```json
{
  "c": 189.84,
  "h": 191.05,
  "l": 188.42,
  "o": 190.10,
  "pc": 189.30,
  "t": 1764150000,
  "symbol": "AAPL",
  "fetched_at": 1764150123
}
```

---

## 🧠 Challenges and Lessons Learned

### Kafka `KafkaTimeoutError` from the host machine

My first producer run failed with a `KafkaTimeoutError`. The cause was the Kafka listener configuration: a producer running on my laptop (outside Docker) cannot use the internal address `kafka:29092`. The fix was to expose a separate **host listener** and point the producer at `localhost:29092`.

**Lesson:** Kafka advertises its own address back to clients, so containers and host machines need different listeners. Services inside Docker use `kafka:<internal port>`; scripts on your machine use `localhost:<host port>`.

### Other early notes

| Challenge | Solution |
|-----------|----------|
| `Cannot connect to the Docker daemon` | Start Docker Desktop and wait for the engine to run |
| Port already in use | Change the host side of the mapping, e.g. `"8081:8080"` |
| Kafka restarting repeatedly | Check Zookeeper first with `docker compose logs zookeeper` |
| Airflow login fails | Re-run the `users create` command from Step 4 |
| Containers slow or crashing | Give Docker Desktop at least 4 GB RAM |

## 🛠️ Handy Commands

```bash
docker compose logs -f kafka      # follow one service's logs
docker compose restart kafka      # restart one service
docker compose down               # stop all (data kept)
docker compose down -v            # stop all and delete volumes
```

## ▶️ Quick Start

```bash
git clone https://github.com/<your-username>/stock-market-pipeline.git
cd stock-market-pipeline
python -m venv venv && source venv/bin/activate
docker compose up -d
```

## 🔜 Up Next

**Phase 3:** a Kafka consumer plus Airflow DAGs that move the streamed quotes from Kafka into MinIO (the raw data lake) on a schedule.

---

## 👤 Author

**<Your Name>** · Data Professional
[LinkedIn](https://linkedin.com/in/<your-handle>) · [GitHub](https://github.com/<your-username>)

*⭐ If this project helps you learn, consider giving it a star.*
