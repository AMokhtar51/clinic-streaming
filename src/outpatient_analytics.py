import os

import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

#alert
MAX_OUTPATIENT_WAITING_TIME = 30
alerted_visits = set()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
INPUT_TOPICS = "clean.checkins,clean.consultations"
CHECKPOINT_PATH = "/app/checkpoints/outpatient_postgres"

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


# def save_to_postgres(batch_df, batch_id):
#     rows = batch_df.collect()
#     if not rows:
#         print(f"Batch {batch_id}: No metrics to save")
#         return

#     connection = None
#     statement = None
#     sql = """
#         INSERT INTO outpatient_metrics
#         (visit_id, patient_id, clinic, doctor,
#          metric_type, duration_minutes, event_time)
#         VALUES (?, ?, ?, ?, ?, ?, ?)

#         ON CONFLICT (visit_id, metric_type)
#         DO UPDATE SET
#             patient_id = EXCLUDED.patient_id,
#             clinic = EXCLUDED.clinic,
#             doctor = EXCLUDED.doctor,
#             duration_minutes = EXCLUDED.duration_minutes,
#             event_time = EXCLUDED.event_time
#     """

#     try:
#         jvm = spark._jvm
#         connection = jvm.java.sql.DriverManager.getConnection(
#             POSTGRES_JDBC_URL,
#             POSTGRES_USER,
#             POSTGRES_PASSWORD
#         )
#         connection.setAutoCommit(False)
#         statement = connection.prepareStatement(sql)
#         for row in rows:
#             statement.setString(1, row["visit_id"])
#             statement.setString(2, row["patient_id"])
#             statement.setString(3, row["clinic"])
#             statement.setString(4, row["doctor"])
#             statement.setString(5, row["metric_type"])
#             statement.setDouble(6, float(row["duration_minutes"]))
#             timestamp = jvm.java.sql.Timestamp.valueOf(
#                 row["event_time"].strftime("%Y-%m-%d %H:%M:%S")
#             )
#             statement.setTimestamp(7, timestamp)
#             statement.addBatch()

#         statement.executeBatch()
#         connection.commit()
#         print(f"Batch {batch_id}: {len(rows)} metrics saved")

#     except Exception:
#         if connection is not None:
#             connection.rollback()
#         raise

#     finally:
#         if statement is not None:
#             statement.close()
#         if connection is not None:
#             connection.close()

# query = (
#     final_output.writeStream
#     .foreachBatch(save_to_postgres)
#     .option("checkpointLocation", CHECKPOINT_PATH)
#     .trigger(processingTime="5 seconds")
#     .outputMode("update")
#     .start()
# )


# def save_alerts_to_postgres(alerts_df):
#     rows = alerts_df.collect()
#     if not rows:
#         return

#     connection = None
#     statement = None
#     sql = """
#         INSERT INTO outpatient_alerts (alert_key, alert_value)
#         VALUES (?, ?)

#         ON CONFLICT (alert_key) DO NOTHING
#     """

#     try:
#         jvm = spark._jvm
#         connection = jvm.java.sql.DriverManager.getConnection(
#             POSTGRES_JDBC_URL,
#             POSTGRES_USER,
#             POSTGRES_PASSWORD
#         )
#         connection.setAutoCommit(False)
#         statement = connection.prepareStatement(sql)
#         for row in rows:
#             statement.setString(1, row["key"])
#             statement.setString(2, row["value"])
#             statement.addBatch()

#         statement.executeBatch()
#         connection.commit()
#         print(f"{len(rows)} outpatient alerts saved")

#     except Exception:
#         if connection is not None:
#             connection.rollback()
#         raise

#     finally:
#         if statement is not None:
#             statement.close()
#         if connection is not None:
#             connection.close()


def show_results(batch_df, batch_id):
    print(f"\n===== BATCH {batch_id} =====")
    
    batch_df.persist()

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
         
        # save_alerts_to_postgres(alert_messages)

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