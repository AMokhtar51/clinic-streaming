# ClinicFlow Streaming

Real-time analytics for outpatient clinic check-ins and hospital pharmacy prescription queues.

```text
data/*.jsonl -> Kafka (raw.*) -> NiFi ETL -> Kafka (clean.*)
             -> Spark Structured Streaming -> PostgreSQL + alerts
```

**Metrics:** outpatient waiting time, consultation duration, doctor averages, pharmacy waiting/preparation/total time, pharmacy queue length.

**Alerts:** outpatient waiting delay over 30 minutes (including patients still waiting) and pharmacy queue length over 30.

---

## Quick start

**You need:** Docker Desktop (or Docker Engine) and Git.

### 1. Start everything

```bash
docker compose up -d --build
docker compose ps
```

Wait until `kafka` and `postgres` show `healthy`. The first run downloads images (10-20 min), and NiFi needs 1-3 more minutes after that.

### 2. Import the NiFi flow

1. Open <https://localhost:8443/nifi> (login: `admin` / `adminadminadmin`, accept the certificate warning).
2. Drag `src/nifi/clinicflow-clean (v2).json` onto the canvas.
3. Right-click the process group, open **Controller Services**, and enable all of them.
4. Right-click the process group and press **Start**.

### 3. Publish the data to Kafka

```bash
docker compose exec spark python3 src/producer.py
```

### 4. Run the Spark jobs

```bash
docker compose exec -d spark sh -c "/opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  src/outpatient_analytics.py > /tmp/outpatient.log 2>&1"

docker compose exec -d spark sh -c "/opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  src/pharmacy_streaming.py > /tmp/pharmacy.log 2>&1"
```

Watch the logs with `docker compose exec spark tail -f /tmp/outpatient.log` (or `/tmp/pharmacy.log`).

### 5. Check the results

```bash
docker compose exec postgres psql -U clinic -d clinicdb -c \
  "SELECT
     (SELECT count(*) FROM outpatient_metrics) AS outpatient_metrics,
     (SELECT count(*) FROM doctor_stats)        AS doctor_stats,
     (SELECT count(*) FROM pharmacy_metrics)    AS pharmacy_metrics,
     (SELECT count(*) FROM alerts)              AS alerts;"
```

Expected for the committed dataset:

| Table | Rows |
| --- | --- |
| `outpatient_metrics` | 1000 |
| `doctor_stats` | 13 |
| `pharmacy_metrics` | 337 |
| `alerts` | 200 |

Read the alerts topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic alerts --from-beginning
```

### Stop and reset

```bash
docker compose down        # stop, keep data
docker compose down -v     # full reset (re-import the NiFi flow afterwards)
```

---

## Services and ports

| Service | From your computer | From inside Docker |
| --- | --- | --- |
| Kafka | `localhost:9092` | `kafka:19092` |
| PostgreSQL | `localhost:5432` | `postgres:5432` |
| NiFi | <https://localhost:8443/nifi> | `https://nifi:8443` |
| Kafka UI | <http://localhost:8080> | n/a |
| pgAdmin | <http://localhost:5050> | n/a |
| Spark UI | <http://localhost:4040> | n/a |

PostgreSQL login: database `clinicdb`, user `clinic`, password `clinic`.

Inside a container, `localhost` means that container itself, so use `kafka:19092` and `postgres:5432` there.

---

## Kafka topics

| Topic | Description |
| --- | --- |
| `raw.checkins`, `raw.consultations`, `raw.pharmacy` | Raw events from the producer |
| `clean.checkins`, `clean.consultations`, `clean.pharmacy` | Cleaned events from NiFi |
| `alerts` | Threshold alerts from Spark |

---

## Data

One JSON event per line, sorted by `event_time`. `visit_id` links the three files.

| File | Event types |
| --- | --- |
| `data/checkins.jsonl` | `CHECKIN` |
| `data/consultations.jsonl` | `CONSULT_START`, `CONSULT_END` |
| `data/pharmacy.jsonl` | `RX_RECEIVED`, `PREP_STARTED`, `RX_READY` |

The generator adds some dirty data on purpose (null names, lowercase clinics, duplicates, odd timestamps). NiFi fixes null names, clinic casing and timestamps, and removes duplicates.

To regenerate the data:

```bash
docker compose exec spark python3 src/generator.py --visits 1000 --seed 42 --out data
```

---

## Alert rules

| Condition | Alert key |
| --- | --- |
| Waiting time over 30 minutes | `OUTPATIENT_WAITING_DELAY:<visit_id>` |
| Checked in, never started consultation, waited over 30 minutes | `OUTPATIENT_WAITING_DELAY:<visit_id>` |
| Pharmacy queue length over 30 | `PHARMACY_QUEUE_LENGTH` |

Alerts go to the Kafka `alerts` topic and the PostgreSQL `alerts` table. Reruns do not create duplicate rows.

---

## Database

Schema: [`sql/schema.sql`](sql/schema.sql)

| Table | Primary key | Contents |
| --- | --- | --- |
| `outpatient_metrics` | `(visit_id, metric_type)` | waiting time / consultation duration |
| `doctor_stats` | `doctor` | average consultation time and count |
| `pharmacy_metrics` | `prescription_id` | waiting, preparation, total time |
| `alerts` | `alert_key` | alert type, JSON payload, event time |

---

## Project structure

```text
clinic-streaming/
├── docker-compose.yml
├── requirements.txt
├── README.md
├── data/                  source data (JSONL)
├── sql/
│   └── schema.sql
└── src/
    ├── generator.py
    ├── producer.py
    ├── outpatient_analytics.py
    ├── pharmacy_streaming.py
    └── nifi/
        └── clinicflow-clean (v2).json
```

---

## Status

- [x] Data generator
- [x] Kafka producer
- [x] NiFi ETL flow
- [x] Spark Streaming analytics
- [x] PostgreSQL storage
- [x] Alerting (outpatient waiting, pending patients, pharmacy queue)

---

## Team

| Person | Responsibility |
| --- | --- |
| Abdelrahman | Timestamped clinic and pharmacy source data |
| Habiba | Kafka setup and publishing source data to raw topics |
| Marwan | NiFi ETL then publishing cleaned topics with NiFi JSON |
| Basmala | Spark outpatient analytics (waiting times, consultation durations) |
| Maya | Spark pharmacy analytics and alerts |
| Ganna | Storing results in PostgreSQL |