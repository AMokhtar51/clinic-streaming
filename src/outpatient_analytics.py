
import os
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import (col,from_json,to_timestamp,struct,to_json)
from pyspark.sql.types import (StructType,StructField,StringType)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS","kafka:19092")

INPUT_TOPICS = "clean.checkins,clean.consultations"

OUTPUT_TOPIC = "outpatient.metrics"

CHECKPOINT_PATH = "/app/checkpoints/outpatient"

spark = (SparkSession.builder.appName("OutpatientAnalytics").getOrCreate())

spark.sparkContext.setLogLevel("WARN")

event_schema = StructType([
    StructField("event_type", StringType(), True),
    StructField("visit_id", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("patient_name", StringType(), True),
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
    .select(from_json(col("value").cast("string"),event_schema).alias("data"))
    .select("data.*")
    .filter(col("visit_id").isNotNull() & col("event_type").isNotNull() & col("event_time").isNotNull())
    .withColumn("event_timestamp",to_timestamp("event_time"))
    .filter(col("event_timestamp").isNotNull())
)

# One Spark driver keeps the event state.
# Each visit is identified by visit_id.

visit_states = {}

def process_outpatient_batch(batch_df, batch_id):
    global visit_states
    rows = (
        batch_df
        .select("event_type","visit_id","patient_id","clinic","doctor","event_timestamp")
        .orderBy("event_timestamp")
        .collect()
    )

    results = []

    for row in rows:
        visit_id = row["visit_id"]
        if visit_id not in visit_states:
            visit_states[visit_id] = {}

        state = visit_states[visit_id]
        event_type = row["event_type"]
        event_time = row["event_timestamp"]

        if row["patient_id"]:
            state["patient_id"] = row["patient_id"]

        if row["clinic"]:
            state["clinic"] = row["clinic"]

        if row["doctor"]:
            state["doctor"] = row["doctor"]

        if event_type == "CHECKIN":
            state.setdefault("checkin_time", event_time)

        elif event_type == "CONSULT_START":
            state.setdefault("consult_start", event_time)

        elif event_type == "CONSULT_END":
            state.setdefault("consult_end", event_time)

        if ("checkin_time" in state and "consult_start" in state and not state.get("waiting_sent", False)):
            waiting_seconds = (state["consult_start"] - state["checkin_time"]).total_seconds()
            if waiting_seconds >= 0:
                waiting_minutes = round(waiting_seconds / 60, 2)
                state["waiting_sent"] = True
                results.append({
                    "visit_id": visit_id,
                    "patient_id": state.get("patient_id"),
                    "clinic": state.get("clinic"),
                    "doctor": state.get("doctor"),
                    "metric_type": "PATIENT_WAITING_TIME",
                    "duration_minutes": waiting_minutes,
                    "event_time": state["consult_start"].isoformat()
                })

        if ("consult_start" in state and "consult_end" in state and not state.get("consultation_sent", False)):
            duration_seconds = (state["consult_end"] - state["consult_start"]).total_seconds()
            if duration_seconds >= 0:
                consultation_minutes = round(duration_seconds / 60, 2)
                state["consultation_sent"] = True
                results.append({
                    "visit_id": visit_id,
                    "patient_id": state.get("patient_id"),
                    "clinic": state.get("clinic"),
                    "doctor": state.get("doctor"),
                    "metric_type": "CONSULTATION_DURATION",
                    "duration_minutes": consultation_minutes,
                    "event_time": state["consult_end"].isoformat()
                })

    if results:
        output_df = spark.createDataFrame(results)
        kafka_output = (
            output_df
            .select(
                col("visit_id").cast("string").alias("key"),
                to_json(
                    struct("visit_id","patient_id","clinic","doctor","metric_type","duration_minutes","event_time")
                ).alias("value")
            )
        )

        (
            kafka_output.write
            .format("kafka")
            .option("kafka.bootstrap.servers",KAFKA_BOOTSTRAP_SERVERS)
            .option("topic", OUTPUT_TOPIC)
            .save()
        )

        print(f"Batch {batch_id}: {len(results)} metrics published")

        for result in results:
            print(result)

    else:
        print(f"Batch {batch_id}: No completed metrics yet")

query = (
    events.writeStream
    .foreachBatch(process_outpatient_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="5 seconds")
    .start()
)

print("Outpatient Analytics is running...")
print("Reading from:", INPUT_TOPICS)
print("Publishing to:", OUTPUT_TOPIC)

query.awaitTermination()