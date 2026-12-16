-- V4.0 Lean Edition PostgreSQL 16 Serving Schema
-- All timestamps use TIMESTAMPTZ (UTC). Partitions are created dynamically without hardcoded dates.

CREATE TABLE IF NOT EXISTS realtime_decisions (
    event_uuid   UUID NOT NULL,
    station_id   TEXT NOT NULL,
    event_time   TIMESTAMPTZ NOT NULL,
    decision     TEXT NOT NULL,
    valve_status TEXT NOT NULL CHECK (valve_status IN ('ON', 'OFF')),
    ec_w         DOUBLE PRECISION,
    ec_e_72h     DOUBLE PRECISION,
    vwc          DOUBLE PRECISION,
    reason_code  TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_uuid, event_time)
) PARTITION BY RANGE (event_time);

CREATE INDEX IF NOT EXISTS idx_realtime_decisions_station_time
    ON realtime_decisions (station_id, event_time DESC);

-- Idempotently create daily UTC partitions for [UTC today - 2, UTC today + 7] plus a DEFAULT partition.
DO $$
DECLARE
    utc_today   DATE := (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date;
    day_offset  INTEGER;
    part_date   DATE;
    part_name   TEXT;
    range_start TIMESTAMPTZ;
    range_end   TIMESTAMPTZ;
BEGIN
    FOR day_offset IN -2..7 LOOP
        part_date   := utc_today + day_offset;
        part_name   := format('realtime_decisions_%s', to_char(part_date, 'YYYYMMDD'));
        range_start := (part_date::timestamp AT TIME ZONE 'UTC');
        range_end   := ((part_date + 1)::timestamp AT TIME ZONE 'UTC');

        IF to_regclass(format('%I', part_name)) IS NULL THEN
            EXECUTE format(
                'CREATE TABLE %I PARTITION OF realtime_decisions FOR VALUES FROM (%L) TO (%L)',
                part_name,
                range_start,
                range_end
            );
        END IF;
    END LOOP;

    IF to_regclass('realtime_decisions_default') IS NULL THEN
        EXECUTE 'CREATE TABLE realtime_decisions_default PARTITION OF realtime_decisions DEFAULT';
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS station_current_status (
    station_id      TEXT PRIMARY KEY,
    last_event_time TIMESTAMPTZ NOT NULL,
    decision        TEXT NOT NULL DEFAULT 'HOLD',
    valve_status    TEXT NOT NULL DEFAULT 'OFF' CHECK (valve_status IN ('ON', 'OFF')),
    ec_w            DOUBLE PRECISION,
    ec_e_72h        DOUBLE PRECISION,
    vwc             DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Fail-safe view: forces valve_command to 'OFF' whenever telemetry is older than 60 seconds.
CREATE OR REPLACE VIEW valve_command AS
SELECT
    station_id,
    last_event_time,
    decision,
    valve_status AS raw_valve_status,
    CASE
        WHEN (now() - last_event_time) > INTERVAL '60 seconds' THEN 'OFF'
        ELSE valve_status
    END AS valve_command,
    ((now() - last_event_time) > INTERVAL '60 seconds') AS is_failsafe_expired,
    ec_w,
    ec_e_72h,
    vwc,
    updated_at
FROM station_current_status;
