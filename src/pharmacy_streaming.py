import json
import os

import psycopg2
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

MAX_QUEUE_SIZE = 30

KAFKA_BOOTSTRAP_SERVERS = "kafka:19092"
ALERTS_TOPIC = "alerts"

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "clinicdb")
POSTGRES_USER = os.getenv("POSTGRES_USER", "clinic")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "clinic")

queue_alert_active = False

spark = SparkSession.builder \
    .appName("ClinicFlowPharmacyStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

pharmacy_schema = StructType([
    StructField("event_type", StringType(), True),
    StructField("prescription_id", StringType(), True),
    StructField("visit_id", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("medication", StringType(), True),
    StructField("event_time", StringType(), True)
])

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", "clean.pharmacy") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", 500) \
    .load()

parsed_df = kafka_df.select(
    F.from_json(
        F.col("value").cast("string"),
        pharmacy_schema
    ).alias("data")
).select("data.*")

pharmacy_df = parsed_df \
    .filter(
        F.col("prescription_id").isNotNull() &
        F.col("event_type").isNotNull() &
        F.col("event_time").isNotNull()
    ) \
    .withColumn(
        "event_time",
        F.try_to_timestamp(F.col("event_time"))
    ) \
    .filter(F.col("event_time").isNotNull())

prescription_metrics = pharmacy_df \
    .groupBy("prescription_id") \
    .agg(
        F.min(F.when(F.col("event_type") == "RX_RECEIVED", F.col("event_time"))).alias("received_time"),
        F.min(F.when(F.col("event_type") == "PREP_STARTED", F.col("event_time"))).alias("started_time"),
        F.min(F.when(F.col("event_type") == "RX_READY", F.col("event_time"))).alias("ready_time")
    ) \
    .withColumn(
        "waiting_time",
        F.round((F.col("started_time").cast("long") - F.col("received_time").cast("long")) / 60, 2)
    ) \
    .withColumn(
        "preparation_time",
        F.round((F.col("ready_time").cast("long") - F.col("started_time").cast("long")) / 60, 2)
    ) \
    .withColumn(
        "total_time",
        F.round((F.col("ready_time").cast("long") - F.col("received_time").cast("long")) / 60, 2)
    )


def get_db_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )


def save_to_postgres(batch_df, batch_id):
    # Only store complete, non-negative prescriptions. Incomplete prescriptions
    # still count toward the queue but must not create NULL durations in the DB.
    rows = batch_df.filter(
        F.col("waiting_time").isNotNull() &
        F.col("preparation_time").isNotNull() &
        F.col("total_time").isNotNull() &
        (F.col("waiting_time") >= 0) &
        (F.col("preparation_time") >= 0) &
        (F.col("total_time") >= 0)
    ).collect()

    if not rows:
        return

    sql = """
        INSERT INTO pharmacy_metrics
        (prescription_id, received_time, started_time, ready_time,
         waiting_time, preparation_time, total_time)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (prescription_id)
        DO UPDATE SET
            received_time = EXCLUDED.received_time,
            started_time = EXCLUDED.started_time,
            ready_time = EXCLUDED.ready_time,
            waiting_time = EXCLUDED.waiting_time,
            preparation_time = EXCLUDED.preparation_time,
            total_time = EXCLUDED.total_time
    """

    connection = None

    try:
        connection = get_db_connection()

        with connection.cursor() as cursor:
            for row in rows:
                cursor.execute(sql, (
                    row["prescription_id"],
                    row["received_time"],
                    row["started_time"],
                    row["ready_time"],
                    float(row["waiting_time"]) if row["waiting_time"] is not None else None,
                    float(row["preparation_time"]) if row["preparation_time"] is not None else None,
                    float(row["total_time"]) if row["total_time"] is not None else None
                ))

        connection.commit()
        print(f"Batch {batch_id}: {len(rows)} pharmacy metrics saved successfully!")

    except Exception:
        if connection is not None:
            connection.rollback()
        raise

    finally:
        if connection is not None:
            connection.close()


def save_alerts_to_postgres(alerts_df):
    rows = alerts_df.collect()

    if not rows:
        return

    sql = """
        INSERT INTO alerts (alert_key, alert_type, payload, event_time)
        VALUES (%s, %s, %s::JSONB, %s::TIMESTAMP)
        ON CONFLICT (alert_key) DO NOTHING
    """

    connection = None

    try:
        connection = get_db_connection()

        with connection.cursor() as cursor:
            for row in rows:
                payload = json.loads(row["value"])

                cursor.execute(sql, (
                    row["key"],
                    payload["alert_type"],
                    json.dumps(payload),
                    payload.get("event_time")
                ))

        connection.commit()
        print(f"{len(rows)} pharmacy alerts saved successfully!")

    except Exception:
        if connection is not None:
            connection.rollback()
        raise

    finally:
        if connection is not None:
            connection.close()


def publish_alerts(alerts_df):
    alerts_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("topic", ALERTS_TOPIC) \
        .save()

    save_alerts_to_postgres(alerts_df)


def process_batch(batch_df, batch_id):
    global queue_alert_active

    if batch_df.isEmpty():
        return

    batch_df.persist()

    try:
        save_to_postgres(batch_df, batch_id)

        # Build the received/started event timeline so the queue peak inside the
        # batch is visible, not only the queue at the arbitrary batch boundary.
        received = batch_df.filter(F.col("received_time").isNotNull()).select(
            F.col("received_time").alias("ts"),
            F.lit(1).alias("delta")
        )
        started = batch_df.filter(F.col("started_time").isNotNull()).select(
            F.col("started_time").alias("ts"),
            F.lit(-1).alias("delta")
        )
        timeline = (
            received.unionByName(started)
            .groupBy("ts")
            .agg(F.sum("delta").alias("delta"))
            .orderBy("ts")
            .withColumn(
                "queue_length",
                F.sum("delta").over(
                    Window.orderBy("ts").rowsBetween(
                        Window.unboundedPreceding, Window.currentRow
                    )
                )
            )
        )
        max_queue = timeline.agg(F.max("queue_length")).first()[0] or 0
        current_queue = (
            timeline.orderBy(F.col("ts").desc())
            .select("queue_length")
            .first()[0] or 0
        )

        as_of = batch_df.agg(
            F.max(F.greatest("received_time", "started_time", "ready_time"))
        ).first()[0]

        print(f"\n===== BATCH {batch_id} | data up to {as_of} =====")
        print(
            f"Prescriptions: {batch_df.count()} | "
            f"Current queue: {current_queue} | Max queue: {max_queue}"
        )

        if max_queue > MAX_QUEUE_SIZE:
            print(f"WARNING: Long Pharmacy Queue ({max_queue} > {MAX_QUEUE_SIZE})")

            if not queue_alert_active:
                alert = {
                    "alert_type": "PHARMACY_QUEUE_LENGTH",
                    "value": max_queue,
                    "threshold": MAX_QUEUE_SIZE,
                    "event_time": str(as_of),
                    "message": f"{max_queue} prescriptions waiting (limit {MAX_QUEUE_SIZE})"
                }

                # Stable key: a restart or a replay must not create a second
                # row for the same queue condition. The payload still carries
                # the observation time.
                alert_df = spark.createDataFrame(
                    [("PHARMACY_QUEUE_LENGTH", json.dumps(alert))],
                    "key string, value string"
                )

                publish_alerts(alert_df)
                queue_alert_active = True

                print("-> Queue alert sent to Kafka and PostgreSQL")

        elif queue_alert_active:
            queue_alert_active = False
            print("Queue is back to normal")

        batch_df.select(
            F.round(F.avg("waiting_time"), 2).alias("avg_waiting"),
            F.round(F.max("waiting_time"), 2).alias("max_waiting"),
            F.round(F.avg("preparation_time"), 2).alias("avg_preparation"),
            F.round(F.avg("total_time"), 2).alias("avg_total")
        ).show()

    finally:
        batch_df.unpersist()


query = prescription_metrics.writeStream \
    .foreachBatch(process_batch) \
    .outputMode("complete") \
    .option("checkpointLocation", "/app/checkpoints/pharmacy_R2") \
    .trigger(processingTime="10 seconds") \
    .start()

print("Pharmacy Analytics is running...")
query.awaitTermination()
