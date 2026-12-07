CREATE TABLE IF NOT EXISTS outpatient_metrics (
    visit_id VARCHAR(100) NOT NULL,
    metric_type VARCHAR(50) NOT NULL,
    patient_id VARCHAR(100),
    clinic VARCHAR(100),
    doctor VARCHAR(100),
    duration_minutes NUMERIC(10,2),
    event_time TIMESTAMP,
    PRIMARY KEY (visit_id, metric_type)
);

CREATE TABLE IF NOT EXISTS pharmacy_metrics (
    prescription_id VARCHAR(100) PRIMARY KEY,
    received_time TIMESTAMP,
    started_time TIMESTAMP,
    ready_time TIMESTAMP,
    waiting_time NUMERIC(10,2),
    preparation_time NUMERIC(10,2),
    total_time NUMERIC(10,2)
);

CREATE TABLE IF NOT EXISTS doctor_stats (
    doctor VARCHAR(100) PRIMARY KEY,
    avg_consultation_minutes NUMERIC(10,2),
    num_consultations INTEGER,
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    alert_key VARCHAR(255) NOT NULL UNIQUE,
    alert_type VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    event_time TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);