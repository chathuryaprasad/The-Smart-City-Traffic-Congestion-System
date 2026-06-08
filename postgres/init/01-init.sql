-- Initializes databases and tables for the Smart City Traffic System.
-- This runs automatically on the FIRST startup of the Postgres container.

-- 1) Create an Airflow metadata database + user.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'airflow') THEN
    CREATE ROLE airflow LOGIN PASSWORD 'airflow';
  END IF;
END$$;

-- CREATE DATABASE cannot run inside a DO block; use psql's \gexec for an idempotent create.
SELECT format('CREATE DATABASE %I OWNER %I', 'airflow', 'airflow')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'airflow')\gexec

-- 2) Traffic tables live in the default DB created by POSTGRES_DB (traffic).
-- Create a fact table to store all processed traffic readings.
CREATE TABLE IF NOT EXISTS public.traffic (
  id              BIGSERIAL PRIMARY KEY,
  sensor_id       TEXT NOT NULL,
  timestamp       TIMESTAMPTZ NOT NULL,
  vehicle_count   INTEGER NOT NULL CHECK (vehicle_count >= 0),
  avg_speed       NUMERIC(6,2) NOT NULL CHECK (avg_speed >= 0),
  congestion_index NUMERIC(6,2),
  ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS traffic_sensor_ts_idx ON public.traffic (sensor_id, timestamp);
CREATE INDEX IF NOT EXISTS traffic_ts_idx ON public.traffic (timestamp);

-- Create an alerts table for critical events detected by the streaming layer.
CREATE TABLE IF NOT EXISTS public.traffic_alerts (
  id              BIGSERIAL PRIMARY KEY,
  sensor_id       TEXT NOT NULL,
  timestamp       TIMESTAMPTZ NOT NULL,
  vehicle_count   INTEGER NOT NULL CHECK (vehicle_count >= 0),
  avg_speed       NUMERIC(6,2) NOT NULL CHECK (avg_speed >= 0),
  congestion_index NUMERIC(6,2),
  alert_reason    TEXT NOT NULL DEFAULT 'avg_speed_below_threshold',
  created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS traffic_alerts_sensor_ts_idx ON public.traffic_alerts (sensor_id, timestamp);

-- 3) 5-minute tumbling window aggregates (event-time buckets).
-- This helps demonstrate windowing in the stream layer (e.g., 5-minute tumbling windows).
CREATE TABLE IF NOT EXISTS public.traffic_window_5m (
  sensor_id            TEXT NOT NULL,
  window_start         TIMESTAMPTZ NOT NULL,
  window_end           TIMESTAMPTZ NOT NULL,
  event_count          INTEGER NOT NULL CHECK (event_count >= 0),
  vehicle_count_sum    INTEGER NOT NULL CHECK (vehicle_count_sum >= 0),
  avg_speed            NUMERIC(6,2) NOT NULL CHECK (avg_speed >= 0),
  congestion_index     NUMERIC(8,2) NOT NULL,
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (sensor_id, window_start)
);

CREATE INDEX IF NOT EXISTS traffic_window_5m_start_idx ON public.traffic_window_5m (window_start);
