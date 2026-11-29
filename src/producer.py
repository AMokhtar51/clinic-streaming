import json 
import time
from kafka import KafkaProducer
from datetime import datetime


producer = KafkaProducer(
    bootstrap_servers= "localhost:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def get_time(text):
    if "/" in text:
        return datetime.strptime(text, "%d/%m/%Y %H:%M")
    else:
        return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S")


def by_time(row):
    return row[0]



files = {
    "data/checkins.jsonl": "raw.checkins",
    "data/consultations.jsonl": "raw.consultations",
    "data/pharmacy.jsonl": "raw.pharmacy"
}

all_raws = []

for path, topic in files.items():
    with open(path, encoding="utf-8") as f :
        for i in f :
            record = json.loads(i)
            row_time = get_time(record["event_time"])
            all_raws.append((
                row_time,
                topic,
                record
            ))

all_raws.sort(key = by_time)

previous_time = all_raws[0][0]
sent = 0
SPEED_UP = 60

for row_time, topic, record in all_raws:
    gap = (row_time - previous_time).total_seconds()
    time.sleep(gap / SPEED_UP)
    producer.send(topic, key=record["visit_id"], value=record)
    previous_time = row_time
    sent += 1
    if sent % 500 == 0:
        print(sent, "messages sent")

producer.flush()
# print("done, total", sent)