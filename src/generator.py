import argparse
import json
import os
import random
from datetime import datetime, timedelta

from faker import Faker

CLINICS = ["Cardiology", "Pediatrics", "Orthopedics", "Dermatology", "General Medicine"]
MEDICATIONS = ["Amoxicillin", "Paracetamol", "Ibuprofen", "Metformin", "Atorvastatin", "Omeprazole"]
FMT = "%Y-%m-%dT%H:%M:%S"


def ts(dt):
    return dt.strftime(FMT)


def arrival_offset_minutes():
    if random.random() < 0.4:
        value = random.gauss(210, 25)
    else:
        value = random.uniform(0, 480)
    return max(0, min(480, value))


def build_events(n_visits, seed):
    random.seed(seed)
    fake = Faker()
    Faker.seed(seed)

    doctors = {c: [f"Dr. {fake.last_name()}" for _ in range(3)] for c in CLINICS}
    patients = {f"P{i:05d}": fake.name() for i in range(1, n_visits + 1)}
    patient_ids = list(patients)
    day_start = datetime(2026, 11, 30, 8, 0, 0)

    checkins, consults, pharmacy = [], [], []

    for i in range(1, n_visits + 1):
        visit_id = f"V{i:05d}"
        patient_id = random.choice(patient_ids)
        clinic = random.choice(CLINICS)
        doctor = random.choice(doctors[clinic])

        arrival = day_start + timedelta(minutes=arrival_offset_minutes())
        wait = random.randint(60, 120) if random.random() < 0.05 else random.randint(2, 45)
        consult_start = arrival + timedelta(minutes=wait)
        consult_end = consult_start + timedelta(minutes=random.randint(5, 30))

        checkins.append({
            "event_type": "CHECKIN", "visit_id": visit_id, "patient_id": patient_id,
            "patient_name": patients[patient_id], "clinic": clinic, "event_time": ts(arrival),
        })
        for kind, moment in (("CONSULT_START", consult_start), ("CONSULT_END", consult_end)):
            consults.append({
                "event_type": kind, "visit_id": visit_id, "patient_id": patient_id,
                "clinic": clinic, "doctor": doctor, "event_time": ts(moment),
            })

        if random.random() < 0.7:
            rx_id = f"RX{i:05d}"
            received = consult_end + timedelta(minutes=random.randint(1, 3))
            queue_delay = random.randint(40, 90) if random.random() < 0.05 else random.randint(1, 20)
            prep_start = received + timedelta(minutes=queue_delay)
            ready = prep_start + timedelta(minutes=random.randint(3, 15))
            medication = random.choice(MEDICATIONS)
            for kind, moment in (("RX_RECEIVED", received), ("PREP_STARTED", prep_start), ("RX_READY", ready)):
                pharmacy.append({
                    "event_type": kind, "prescription_id": rx_id, "visit_id": visit_id,
                    "patient_id": patient_id, "medication": medication, "event_time": ts(moment),
                })

    for stream in (checkins, consults, pharmacy):
        stream.sort(key=lambda r: r["event_time"])
    return checkins, consults, pharmacy


def corrupt(records):
    out = []
    for r in records:
        r = dict(r)
        roll = random.random()
        if roll < 0.02 and "patient_name" in r:
            r["patient_name"] = None
        elif roll < 0.05 and "clinic" in r:
            r["clinic"] = r["clinic"].lower()
        elif roll < 0.06:
            r["event_time"] = datetime.strptime(r["event_time"], FMT).strftime("%d/%m/%Y %H:%M")
        out.append(r)
        if random.random() < 0.02:
            out.append(dict(r))
    return out


def write_jsonl(path, records):
    with open(path, "w") as f:
        f.writelines(json.dumps(r) + "\n" for r in records)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--visits", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", default="../data")
    args = parser.parse_args()

    os.makedirs(args.out, exist_ok=True)
    checkins, consults, pharmacy = build_events(args.visits, args.seed)
    write_jsonl(os.path.join(args.out, "checkins.jsonl"), corrupt(checkins))
    write_jsonl(os.path.join(args.out, "consultations.jsonl"), corrupt(consults))
    write_jsonl(os.path.join(args.out, "pharmacy.jsonl"), corrupt(pharmacy))
