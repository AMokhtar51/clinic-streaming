CREATE TABLE IF NOT EXISTS outpatient_metrics (
    visit_id TEXT NOT NULL,
    patient_id TEXT,
    clinic TEXT,
    doctor TEXT,
    metric_type TEXT NOT NULL,
    duration_minutes DOUBLE PRECISION,
    event_time TIMESTAMP,
    PRIMARY KEY (visit_id, metric_type)
);

CREATE TABLE IF NOT EXISTS doctor_stats (
    doctor TEXT PRIMARY KEY,
    avg_consultation_minutes DOUBLE PRECISION,
    num_consultations INTEGER,
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pharmacy_metrics (
    prescription_id TEXT PRIMARY KEY,
    received_time TIMESTAMP,
    started_time TIMESTAMP,
    ready_time TIMESTAMP,
    waiting_time DOUBLE PRECISION,
    preparation_time DOUBLE PRECISION,
    total_time DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_key TEXT PRIMARY KEY,
    alert_type TEXT,
    payload JSONB,
    event_time TIMESTAMP
);