import os

import pyspark.sql.functions as F
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType
import json
import psycopg2

#alert
MAX_OUTPATIENT_WAITING_TIME = 30
alerted_visits = set()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
INPUT_TOPICS = "clean.checkins,clean.consultations"
CHECKPOINT_PATH = "/app/checkpoints/outpatient_display"

POSTGRES_JDBC_URL = os.getenv("POSTGRES_JDBC_URL")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

spark = SparkSession.builder.appName("OutpatientAnalytics").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

event_schema = StructType([
    StructField("event_type", StringType(), True),
    StructField("visit_id", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("clinic", StringType(), True),
    StructField("doctor", StringType(), True),
    StructField("event_time", StringType(), True)
])

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", INPUT_TOPICS)
    .option("startingOffsets", "earliest")
    .load()
)

events = (
    kafka_stream
    .select(F.from_json(F.col("value").cast("string"), event_schema).alias("data"))
    .select("data.*")
    .filter(F.col("visit_id").isNotNull() & F.col("event_type").isNotNull() & F.col("event_time").isNotNull())
    .withColumn("event_timestamp", F.try_to_timestamp(F.col("event_time")))
    .filter(F.col("event_timestamp").isNotNull())
)

visit_metrics = events.groupBy("visit_id").agg(
    F.min(F.when(F.col("event_type") == "CHECKIN", F.col("event_timestamp").cast("long"))).alias("checkin_time"),
    F.min(F.when(F.col("event_type") == "CONSULT_START", F.col("event_timestamp").cast("long"))).alias("consult_start"),
    F.min(F.when(F.col("event_type") == "CONSULT_END", F.col("event_timestamp").cast("long"))).alias("consult_end"),
    F.max("patient_id").alias("patient_id"),
    F.max("clinic").alias("clinic"),
    F.max("doctor").alias("doctor")
)

result_df = visit_metrics.withColumn(
    "waiting_minutes", F.round((F.col("consult_start") - F.col("checkin_time")) / 60.0, 2)
).withColumn(
    "consultation_minutes", F.round((F.col("consult_end") - F.col("consult_start")) / 60.0, 2)
)

final_output = (
    result_df.select(
        "visit_id", "patient_id", "clinic", "doctor",
        F.explode(F.array(
            F.struct(
                F.lit("PATIENT_WAITING_TIME").alias("metric_type"),
                F.col("waiting_minutes").alias("duration_minutes"),
                F.col("consult_start").cast("timestamp").alias("event_time")
            ),
            F.struct(
                F.lit("CONSULTATION_DURATION").alias("metric_type"),
                F.col("consultation_minutes").alias("duration_minutes"),
                F.col("consult_end").cast("timestamp").alias("event_time")
            )
        )).alias("m")
    )
    .select("visit_id", "patient_id", "clinic", "doctor", "m.*")
    .filter(F.col("duration_minutes").isNotNull() & (F.col("duration_minutes") >= 0))
)



def save_to_postgres(batch_df, batch_id):
    rows = batch_df.collect()

    if not rows:
        print(f"Batch {batch_id}: No metrics to save")
        return

    connection = None
    cursor = None

    sql = """
        INSERT INTO outpatient_metrics
        (visit_id, patient_id, clinic, doctor,
         metric_type, duration_minutes, event_time)
        VALUES (%s, %s, %s, %s, %s, %s, %s)

        ON CONFLICT (visit_id, metric_type)
        DO UPDATE SET
            patient_id = EXCLUDED.patient_id,
            clinic = EXCLUDED.clinic,
            doctor = EXCLUDED.doctor,
            duration_minutes = EXCLUDED.duration_minutes,
            event_time = EXCLUDED.event_time
    """

    try:
        connection = psycopg2.connect(
            host="postgres",
            port=5432,
            dbname="clinicdb",
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )

        cursor = connection.cursor()

        values = [
            (
                row["visit_id"],
                row["patient_id"],
                row["clinic"],
                row["doctor"],
                row["metric_type"],
                float(row["duration_minutes"]),
                row["event_time"]
            )
            for row in rows
        ]

        cursor.executemany(sql, values)
        connection.commit()

        print(
            f"Batch {batch_id}: {len(rows)} outpatient metrics "
            "saved successfully!"
        )

    except Exception:
        if connection is not None:
            connection.rollback()
        raise

    finally:
        if cursor is not None:
            cursor.close()

        if connection is not None:
            connection.close()



def save_alerts_to_postgres(alerts_df):
    rows = alerts_df.collect()

    if not rows:
        return

    connection = None
    cursor = None

    sql = """
        INSERT INTO alerts
        (alert_key, alert_type, payload, event_time)
        VALUES (%s, %s, %s::JSONB, %s::TIMESTAMP)
        ON CONFLICT (alert_key) DO NOTHING
    """

    try:
        connection = psycopg2.connect(
            host="postgres",
            port=5432,
            dbname="clinicdb",
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )

        cursor = connection.cursor()

        values = []

        for row in rows:
            payload = json.loads(row["value"])

            values.append((
                row["key"],
                payload["alert_type"],
                row["value"],
                payload.get("event_time")
            ))

        cursor.executemany(sql, values)
        connection.commit()

        print(f"{len(rows)} outpatient alerts saved successfully!")

    except Exception:
        if connection is not None:
            connection.rollback()
        raise

    finally:
        if cursor is not None:
            cursor.close()

        if connection is not None:
            connection.close()

def show_results(batch_df, batch_id):
    print(f"\n===== BATCH {batch_id} =====")
    
    batch_df.persist()

    save_to_postgres(batch_df, batch_id)

    batch_df.groupBy("metric_type").count().show()

    batch_df.show(20, truncate=False)

      # Check outpatient waiting time
    waiting_alerts = batch_df.filter(
        (F.col("metric_type") == "PATIENT_WAITING_TIME") &
        (F.col("duration_minutes") > MAX_OUTPATIENT_WAITING_TIME)
    )

    # Get visits that have not been alerted before
    new_visits = [
        row["visit_id"]
        for row in waiting_alerts.select("visit_id").distinct().collect()
        if row["visit_id"] not in alerted_visits
    ]

    if new_visits:
        alerts_to_send = waiting_alerts.filter(
            F.col("visit_id").isin(new_visits)
        )

        alert_messages = alerts_to_send.select(
            F.concat(F.lit("OUTPATIENT_WAITING_DELAY:"), F.col("visit_id")).alias("key"),
            F.to_json(
                F.struct(
                    F.lit("OUTPATIENT_WAITING_DELAY").alias("alert_type"),
                    F.col("visit_id"),
                    F.col("patient_id"),
                    F.col("clinic"),
                    F.col("doctor"),
                    F.col("duration_minutes").alias("waiting_minutes"),
                    F.date_format("event_time", "yyyy-MM-dd HH:mm:ss").alias("event_time")
                )
            ).alias("value")
        )

        alert_messages.write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("topic", "alerts") \
            .save()
         
        save_alerts_to_postgres(alert_messages)

        alerted_visits.update(new_visits)

        print(f"Sent {len(new_visits)} outpatient waiting alerts")

    batch_df.unpersist()

query = (
    final_output.writeStream
    .foreachBatch(show_results)
    .outputMode("update")
    .option(
        "checkpointLocation",
        "/app/checkpoints/outpatient_display"
    )
    .trigger(processingTime="10 seconds")
    .start()
)

print("Outpatient Analytics is running...")
query.awaitTermination()