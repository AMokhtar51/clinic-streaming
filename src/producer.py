import json
import os
import time
from datetime import datetime

from kafka import KafkaProducer

DATA_DIR = "data"
BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)
SPEED = 60

FILES = {
    "checkins.jsonl": "raw.checkins",
    "consultations.jsonl": "raw.consultations",
    "pharmacy.jsonl": "raw.pharmacy",
}


def get_time(text):
    if "/" in text:
        return datetime.strptime(text, "%d/%m/%Y %H:%M")

    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S")


def load_events():
    events = []

    for filename, topic in FILES.items():
        with open(os.path.join(DATA_DIR, filename), encoding="utf-8") as file:
            for line in file:
                if not line.strip():
                    continue

                record = json.loads(line)
                events.append((get_time(record["event_time"]), topic, record))

    events.sort(key=lambda event: event[0])
    return events


def main():
    events = load_events()

    if not events:
        print("No events found!")
        return

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda key: key.encode("utf-8"), # type: ignore
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )

    previous_time = events[0][0]

    for sent, (event_time, topic, record) in enumerate(events, start=1):
        if SPEED > 0:
            gap = (event_time - previous_time).total_seconds()
            time.sleep(max(gap, 0) / SPEED)

        producer.send(
            topic,
            key=str(record["visit_id"]),
            value=record
        )

        previous_time = event_time

        if sent % 500 == 0:
            print(f"{sent} messages sent")

    producer.flush()
    producer.close()

    print(f"Finished! Total messages sent: {len(events)}")


if __name__ == "__main__":
    main()
