# ClinicFlow Streaming

Real-time analytics for outpatient clinic check-ins and hospital pharmacy prescription queues.

```text
Generator -> Kafka (raw.*) -> NiFi (clean) -> Kafka (clean.*) -> Spark Streaming -> PostgreSQL + alerts
```

**Metrics:** consultation duration, prescription preparation time, outpatient waiting delay, pharmacy queue length.
**Alerts:** raised when waiting delays or pharmacy queues exceed a threshold.

## Quick Start

You only need **Docker Desktop**, **Git**, and **VS Code**. Kafka, NiFi, Spark, Python, Java, and PostgreSQL all run inside Docker.

1. Install [Docker Desktop](https://www.docker.com/products/docker-desktop/) (keep the WSL 2 default) and wait for **Engine running**.
2. Clone and start:

```bash
git clone https://github.com/AMokhtar51/clinic-streaming.git
cd clinicflow-streaming
docker compose up -d
```

1. Open NiFi at <https://localhost:8443/nifi> (accept the certificate warning) and log in with `admin` / `adminadminadmin`.

The first run downloads images (10 to 20 minutes). NiFi needs 1 to 3 minutes before its page loads. `kafka-init` exits after creating the topics, which is normal.

## Services

| Service | From your computer | From inside Docker |
| --- | --- | --- |
| Kafka | `localhost:9092` | `kafka:19092` |
| PostgreSQL | `localhost:5432` | `postgres:5432` |
| NiFi | <https://localhost:8443/nifi> | n/a |
| Kafka UI | <http://localhost:8080> | n/a |
| pgAdmin | <http://localhost:5050> (`demo@example.com` / `secret`) | n/a |
| Spark UI (while a job runs) | <http://localhost:4040> | n/a |

PostgreSQL login: database `clinicdb`, user `clinic`, password `clinic`.

**Inside a container, `localhost` means that container itself.** In NiFi and in code running in the Spark container, use `kafka:19092` and `postgres:5432`. The Spark container already has `KAFKA_BOOTSTRAP_SERVERS` and `POSTGRES_*` environment variables set.

## Kafka Topics

Created automatically at startup (edit the list under `kafka-init` in `docker-compose.yml`).

| Topic | Description |
| :--- | :--- |
| `raw.checkins`, `raw.consultations`, `raw.pharmacy` | Raw events from the producer |
| `clean.checkins`, `clean.consultations`, `clean.pharmacy` | Validated events from NiFi |
| `alerts` | Threshold alerts from Spark |

Browse messages in Kafka UI.

## Data

One JSON event per line, sorted by `event_time` (`YYYY-MM-DDTHH:MM:SS`). `visit_id` links all three files.

| File | Event types |
| :--- | :--- |
| `checkins.jsonl` | CHECKIN |
| `consultations.jsonl` | CONSULT_START, CONSULT_END |
| `pharmacy.jsonl` | RX_RECEIVED, PREP_STARTED, RX_READY |

**Intentionally dirty (for NiFi to fix):** null patient names, lowercase clinic names, duplicate events, and about 1% of timestamps in `dd/mm/YYYY HH:MM` format.
**Intentional alert cases:** about 5% of waits and pharmacy delays are very long, with an arrival peak near 11:30.

## Working on the Project

Edit files in `src/` with VS Code. The Spark container sees changes instantly.

**Generate data:**

```bash
docker compose exec spark python src/generator.py --visits 1000 --seed 42 --out data
```

**Publish data to Kafka** (replays events paced by `event_time`):

```bash
docker compose exec spark python src/producer.py
```

Running the producer twice adds every event twice. To start clean, use `docker compose down -v`.

**Run a Spark job:**

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.postgresql:postgresql:42.7.4 \
  src/your_job.py
```

**NiFi:** consume `raw.*` and publish to `clean.*`, using `kafka:19092` as the broker in the Kafka processors. Export finished flows as JSON into `nifi/` and commit them.

**PostgreSQL:** put table definitions in `sql/`. They run only the first time the database is created. Open a SQL shell with:

```bash
docker compose exec postgres psql -U clinic -d clinicdb
```

**Add a Python package:** add it to the `pip install` line of the `spark` service in `docker-compose.yml`, then run `docker compose up -d`.

## Daily Commands

| Task | Command |
| --- | --- |
| Start everything | `docker compose up -d` |
| See what is running | `docker compose ps` |
| Watch logs | `docker compose logs -f <service>` |
| Stop (keeps everything) | `docker compose stop` |
| Remove containers (keeps data) | `docker compose down` |
| **Erase all data** | `docker compose down -v` |

## Project Structure

```text
clinicflow-streaming/
├── docker-compose.yml
├── README.md
├── data/        generated JSONL files
├── src/         generator.py, producer.py, Spark jobs
├── sql/         PostgreSQL init scripts
└── nifi/        exported NiFi flows
```

## Team

| Person | Responsibility |
| :--- | :--- |
| Abdelrahman | Timestamped clinic and pharmacy source data |
| Habiba | Kafka setup and publishing source data to raw topics |
| Marwan | NiFi ETL then publishing cleaned topics with NiFi JSON |
| Basmala | Spark outpatient analytics (waiting times, consultation durations) |
| Maya | Spark pharmacy analytics and alerts |
| Ganna | Storing results in PostgreSQL |

## Status

- [x] Data generator
- [x] Kafka producer
- [ ] NiFi ETL flow
- [ ] Spark Streaming analytics
- [ ] PostgreSQL storage
- [ ] Alerting
- [ ] Demo and documentation
