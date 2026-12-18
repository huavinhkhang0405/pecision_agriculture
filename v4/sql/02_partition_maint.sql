-- V4.0 Lean Edition PostgreSQL 16 Partition Maintenance (Idempotent, Dynamic UTC Dates)
-- Ensures upcoming daily UTC partitions [D..D+7] exist and provides a safe helper to list
-- expired daily partitions strictly older than retention_days (minimum enforced: 3 days).
--
-- Note on concurrent detachment:
-- PostgreSQL forbids `ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY` inside a multi-statement
-- transaction block, AND PostgreSQL 16 raises SQLSTATE 0A000 ("cannot detach partitions
-- concurrently when a default partition exists") when `realtime_decisions_default` is present.
-- Callers (e.g., `v4/src/streaming/maint_worker.py`) MUST run with `autocommit = True`,
-- attempt `SET lock_timeout = '2000ms'` + `DETACH PARTITION <name> CONCURRENTLY`, and on
-- 0A000 fall back to `SET lock_timeout = '2000ms'` + `ALTER TABLE realtime_decisions DETACH PARTITION <name>`.

DO $$
DECLARE
    utc_today   DATE := (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date;
    day_offset  INTEGER;
    part_date   DATE;
    part_name   TEXT;
    range_start TIMESTAMPTZ;
    range_end   TIMESTAMPTZ;
BEGIN
    FOR day_offset IN 0..7 LOOP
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

CREATE OR REPLACE FUNCTION v4_list_detachable_partitions(retention_days INT DEFAULT 3)
RETURNS TABLE (
    partition_name TEXT,
    partition_date DATE
)
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
    effective_retention INT := GREATEST(COALESCE(retention_days, 3), 3);
    cutoff_date         DATE := (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date - effective_retention;
BEGIN
    RETURN QUERY
    SELECT
        c.relname::TEXT AS partition_name,
        to_date(substring(c.relname FROM 'realtime_decisions_([0-9]{8})$'), 'YYYYMMDD') AS partition_date
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    JOIN pg_class p ON p.oid = i.inhparent
    JOIN pg_namespace n ON n.oid = p.relnamespace
    WHERE n.nspname = current_schema()
      AND p.relname = 'realtime_decisions'
      AND c.relname ~ '^realtime_decisions_[0-9]{8}$'
      AND to_date(substring(c.relname FROM 'realtime_decisions_([0-9]{8})$'), 'YYYYMMDD') < cutoff_date
    ORDER BY partition_date ASC;
END
$$;
