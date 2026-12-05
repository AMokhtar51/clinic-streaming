import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

MAX_WAITING_TIME = 30
MAX_QUEUE_SIZE = 30

KAFKA_BOOTSTRAP_SERVERS = "kafka:19092"
ALERTS_TOPIC = "alerts"

# PostgreSQL connection settings
# POSTGRES_JDBC_URL = os.getenv("POSTGRES_JDBC_URL")
# POSTGRES_USER = os.getenv("POSTGRES_USER")
# POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

alerted_prescriptions = set()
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

# raw.no38 .option("maxOffsetsPerTrigger", 500)  # Limits messages per trigger for testing; not needed when running the producer live.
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
    .filter(
        F.col("event_time").isNotNull()
    )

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


# def save_to_postgres(batch_df, batch_id):
#     rows = batch_df.collect()
#     if not rows:
#         print(f"Batch {batch_id}: No metrics to save")
#         return
#
#     connection = None
#     statement = None
#
#     sql = """
#         INSERT INTO pharmacy_metrics
#         (prescription_id, received_time, started_time, ready_time,
#          waiting_time, preparation_time, total_time)
#         VALUES (?, ?, ?, ?, ?, ?, ?)
#
#         ON CONFLICT (prescription_id)
#         DO UPDATE SET
#             received_time = EXCLUDED.received_time,
#             started_time = EXCLUDED.started_time,
#             ready_time = EXCLUDED.ready_time,
#             waiting_time = EXCLUDED.waiting_time,
#             preparation_time = EXCLUDED.preparation_time,
#             total_time = EXCLUDED.total_time
#     """
#
#     try:
#         jvm = spark._jvm
#         connection = jvm.java.sql.DriverManager.getConnection(
#             POSTGRES_JDBC_URL,
#             POSTGRES_USER,
#             POSTGRES_PASSWORD
#         )
#         connection.setAutoCommit(False)
#         statement = connection.prepareStatement(sql)
#
#         for row in rows:
#             statement.setString(1, row["prescription_id"])
#
#             for index, column in enumerate(
#                 ["received_time", "started_time", "ready_time"], start=2
#             ):
#                 value = row[column]
#                 if value is not None:
#                     timestamp = jvm.java.sql.Timestamp.valueOf(
#                         value.strftime("%Y-%m-%d %H:%M:%S")
#                     )
#                     statement.setTimestamp(index, timestamp)
#                 else:
#                     statement.setNull(
#                         index, jvm.java.sql.Types.TIMESTAMP
#                     )
#
#             for index, column in enumerate(
#                 ["waiting_time", "preparation_time", "total_time"], start=5
#             ):
#                 value = row[column]
#                 if value is not None:
#                     statement.setDouble(index, float(value))
#                 else:
#                     statement.setNull(
#                         index, jvm.java.sql.Types.DOUBLE
#                     )
#
#             statement.addBatch()
#
#         statement.executeBatch()
#         connection.commit()
#         print(f"Batch {batch_id}: {len(rows)} metrics saved to PostgreSQL")
#
#     except Exception:
#         if connection is not None:
#             connection.rollback()
#         raise
#
#     finally:
#         if statement is not None:
#             statement.close()
#         if connection is not None:
#             connection.close()

# def save_alerts_to_postgres(alerts_df):
#     rows = alerts_df.collect()
#     if not rows:
#         return
#
#     connection = None
#     statement = None
#
#     sql = """
#         INSERT INTO pharmacy_alerts (alert_key, alert_value)
#         VALUES (?, ?)
#         ON CONFLICT (alert_key) DO NOTHING
#     """
#
#     try:
#         jvm = spark._jvm
#         connection = jvm.java.sql.DriverManager.getConnection(
#             POSTGRES_JDBC_URL,
#             POSTGRES_USER,
#             POSTGRES_PASSWORD
#         )
#         connection.setAutoCommit(False)
#         statement = connection.prepareStatement(sql)
#
#         for row in rows:
#             statement.setString(1, row["key"])
#             statement.setString(2, row["value"])
#             statement.addBatch()
#
#         statement.executeBatch()
#         connection.commit()
#         print(f"{len(rows)} alerts saved to PostgreSQL")
#
#     except Exception:
#         if connection is not None:
#             connection.rollback()
#         raise
#
#     finally:
#         if statement is not None:
#             statement.close()
#         if connection is not None:
#             connection.close()


def publish_alerts(alerts_df):
    alerts_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("topic", ALERTS_TOPIC) \
        .save()
    
    # save_alerts_to_postgres(alerts_df)


def process_batch(batch_df, batch_id):
    global queue_alert_active

    if batch_df.isEmpty():
        return

    # save_to_postgres(batch_df, batch_id)
    
    batch_df.persist()


    queue_length = batch_df.filter(
        F.col("received_time").isNotNull() & F.col("started_time").isNull()
    ).count()

    as_of = batch_df.agg(
        F.max(F.greatest("received_time", "started_time", "ready_time"))
    ).first()[0]

    long_waits = batch_df.filter(F.col("waiting_time") > MAX_WAITING_TIME)

    print(f"\n===== BATCH {batch_id} | data up to {as_of} =====")
    print(f"Prescriptions: {batch_df.count()} | Queue length: {queue_length}")

   
    if queue_length > MAX_QUEUE_SIZE:
        print(f"WARNING: Long Pharmacy Queue ({queue_length} > {MAX_QUEUE_SIZE})")
        if not queue_alert_active:
            alert = {
                "alert_type": "PHARMACY_QUEUE_LENGTH",
                "value": queue_length,
                "threshold": MAX_QUEUE_SIZE,
                "event_time": str(as_of),
                "message": f"{queue_length} prescriptions waiting (limit {MAX_QUEUE_SIZE})"
            }
            publish_alerts(spark.createDataFrame(
                [(f"Long Pharmacy Queue:{as_of}", json.dumps(alert))],
                "key string, value string"
            ))
            queue_alert_active = True
            print("-> queue alert sent to Kafka topic 'alerts'")
    elif queue_alert_active:
        queue_alert_active = False
        print("Queue is back to normal")

    
    new_waits = long_waits
    if alerted_prescriptions:
        new_waits = long_waits.filter(~F.col("prescription_id").isin(*alerted_prescriptions))

    new_ids = [r.prescription_id for r in new_waits.select("prescription_id").collect()]

    if new_ids:
        publish_alerts(new_waits.select(
            F.concat(F.lit("LONG_PHARMACY_WAIT:"), F.col("prescription_id")).alias("key"),
            F.to_json(F.struct(
                F.lit("LONG_PHARMACY_WAIT").alias("alert_type"),
                F.col("prescription_id"),
                F.col("waiting_time").alias("value"),
                F.lit(MAX_WAITING_TIME).alias("threshold"),
                F.date_format("started_time", "yyyy-MM-dd HH:mm:ss").alias("event_time"),
                F.concat(
                    F.lit("Prescription "), F.col("prescription_id"), F.lit(" waited "),
                    F.col("waiting_time").cast("string"), F.lit(" min before preparation")
                ).alias("message")
            )).alias("value")
        ))
        alerted_prescriptions.update(new_ids)
        print(f"-> {len(new_ids)} new waiting alerts sent to Kafka topic 'alerts'")

    print(f"Long waiting alerts so far (> {MAX_WAITING_TIME} min): {long_waits.count()}")
    long_waits.orderBy(F.desc("waiting_time")).show(10, truncate=False)

    batch_df.select(
        F.round(F.avg("waiting_time"), 2).alias("avg_waiting"),
        F.round(F.max("waiting_time"), 2).alias("max_waiting"),
        F.round(F.avg("preparation_time"), 2).alias("avg_preparation"),
        F.round(F.avg("total_time"), 2).alias("avg_total")
    ).show()

    batch_df.unpersist()

query = prescription_metrics.writeStream \
    .foreachBatch(process_batch) \
    .outputMode("complete") \
    .option("checkpointLocation", f"/app/checkpoints/pharmacy_R2") \
    .trigger(processingTime="10 seconds") \
    .start()

print("Pharmacy Analytics is running...")
query.awaitTermination()