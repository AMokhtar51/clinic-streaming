# ClinicFlow Streaming

Real-time analytics for outpatient clinic check-ins and hospital pharmacy prescription queues, built on a Kafka, NiFi, and Spark streaming pipeline.

## Overview

The system ingests timestamped events from appointment kiosks, consultation room status updates, and pharmacy dispensing counters. It computes operational metrics in real time and raises alerts when service thresholds are breached.

**Key metrics**
- Average doctor consultation duration
- Prescription preparation turnaround time
- Outpatient waiting delays
- Pharmacy pickup queue length

**Alerts**
- Triggered when waiting delays or pharmacy queues exceed configured thresholds

## Architecture

```
Event simulator (Python)
        |
        v
Kafka (raw topics)
        |
        v
Apache NiFi (ETL: validate, clean, enrich)
        |
        v
Kafka (clean topics)
        |
        v
Spark Structured Streaming (windowed analytics)
        |
        v
PostgreSQL (metrics) + alerts
```

## Setup

You only need **Docker Desktop**, **Git**, and **VS Code**. Everything else (Kafka, NiFi, Spark, Python, Java, PostgreSQL) runs inside Docker, so you do **not** install Python, Java, winutils, or conda.

### 1. Install the tools

Download Docker from https://www.docker.com/products/docker-desktop/.

- Accept the default **WSL 2** option for Docker on Windows. Docker manages it, and you never need to use WSL yourself.
- Restart your computer if asked.
- Open **Docker Desktop** and wait until it says **Engine running**.
- If Docker complains about virtualization, enable **Virtualization (VT-x / AMD-V)** in your BIOS.

### 2. Clone the repo

```bash
git clone https://github.com/AMokhtar51/clinicflow-streaming.git
cd clinicflow-streaming
```

### 3. Start everything

```bash
docker compose up -d --build
```

- The first run downloads images and builds the Spark/Python image, which can take **10 to 20 minutes**. Later runs take seconds.
- NiFi needs **1 to 3 minutes** after the containers start before its page loads.
- Check status with `docker compose ps`. `kafka-init` should show as exited, since it only creates the topics and stops.

Then open NiFi at https://localhost:8443/nifi, accept the browser certificate warning, and log in with `admin` / `adminadminadmin`.

You are ready.

## Service Addresses

| Service | From your browser or computer | From inside Docker (NiFi, Spark container) |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:19092` |
| NiFi UI | https://localhost:8443/nifi | n/a |
| Kafka UI | http://localhost:8080 | n/a |
| PostgreSQL | `localhost:5432` | `postgres:5432` |
| Spark UI (while a job runs) | http://localhost:4040 | n/a |

PostgreSQL login: database `clinicdb`, user `clinic`, password `clinic`.

**Important:** inside a container, `localhost` means that container itself. Use `kafka:19092` and `postgres:5432` in NiFi and in code that runs in the Spark container. Use `localhost` only from your own computer (for example a DB client like DBeaver).

## Kafka Topics

These are created automatically on startup (edit the list in `docker-compose.yml` under `kafka-init` to change them):

- `raw.checkins`, `raw.consultations`, `raw.pharmacy`
- `clean.checkins`, `clean.consultations`, `clean.pharmacy`
- `alerts`

Browse them and their messages in Kafka UI at http://localhost:8080, or list them from the terminal:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

## Working on the Project

**Code:** edit files in `src/` with VS Code as normal. The Spark container sees changes instantly, with no rebuild.

**Run a script (simulator, Spark job, anything):**

```bash
docker compose exec spark python src/your_script.py
```

**Use Kafka from Spark:** the Kafka and PostgreSQL connectors are downloaded on first use. Build your session like this:

```python
spark = (
    SparkSession.builder
    .appName("clinicflow")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.postgresql:postgresql:42.7.3",
    )
    .getOrCreate()
)
```

The connector version must match the Spark version in `requirements.txt`.

**NiFi:** build flows in the UI. Use `kafka:19092` as the Kafka broker in the Kafka processors. Export finished flows as JSON into the `nifi/` folder and commit them.

**PostgreSQL:** open a SQL shell, or connect a client (DBeaver, VS Code extension) to `localhost:5432`:

```powershell
docker compose exec postgres psql -U clinic -d clinicdb
```

Put table definitions in `sql/init.sql`.

**Add a Python package:** add it to `requirements.txt`, then run `docker compose build spark` and `docker compose up -d`.

## Daily Commands

| Task | Command |
|---|---|
| Start everything | `docker compose up -d` |
| See what is running | `docker compose ps` |
| Watch a service's logs | `docker compose logs -f nifi` (or `kafka`, `postgres`, `spark`) |
| Run a script | `docker compose exec spark python src/<file>.py` |
| Stop (keeps everything) | `docker compose stop` |
| Remove containers (keeps data) | `docker compose down` |
| **Erase all data** | `docker compose down -v` |

Stop the stack when you are not working to free memory.

## What Is Kept and What Is Lost

| | `stop` / `start` | `down` | `down -v` |
|---|---|---|---|
| PostgreSQL tables | kept | kept | **erased** |
| NiFi flows | kept | kept | **erased** |
| Kafka topics and messages | kept | lost (topics are recreated empty on next start) | lost |

Everyone runs a **separate local stack**, so data is not shared between teammates. Share code, `sql/init.sql`, and exported NiFi flows through Git.

`sql/init.sql` runs only when the database is created for the first time. To apply edits to it, run `docker compose down -v` (this erases the database).

## Troubleshooting

| Problem | Fix |
|---|---|
| `docker` is not recognized | Install Docker Desktop, then reopen the terminal |
| Cannot connect to the Docker daemon | Start Docker Desktop and wait for **Engine running** |
| Virtualization error | Enable VT-x / AMD-V in the BIOS |
| Port already in use (5432, 9092, 8443, 8080, 4040) | Stop the other program, or change the **left** number in that port mapping, e.g. `"5433:5432"` |
| NiFi page does not load | Wait 1 to 3 minutes; check `docker compose logs nifi` |
| NiFi or other containers keep crashing | Give Docker more memory: Docker Desktop > Settings > Resources, and close heavy apps |
| Spark says it cannot find the Kafka source | Add the connector package (see Working on the Project) |
| Anything else | Read the log: `docker compose logs <service>` |

## Project Structure

```
clinicflow-streaming/
├── docker-compose.yml
├── requirements.txt
├── README.md
├── sql/init.sql
├── .gitignore
```

## Project Status

- [x] Docker environment (Kafka, NiFi, PostgreSQL, Spark)
- [ ] Event schema and topic design
- [ ] Python event simulator (Kafka producer)
- [ ] NiFi ETL flow
- [ ] Spark Streaming analytics
- [ ] PostgreSQL storage
- [ ] Alerting
- [ ] Demo and documentation

## Team

- Abdelrahman ([@AMokhtar51](https://github.com/AMokhtar51))
- Add teammates here