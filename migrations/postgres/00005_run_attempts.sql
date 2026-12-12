-- +goose Up
ALTER TABLE etl.run_log
    ADD COLUMN failed_stage text,
    ADD COLUMN rows_published bigint NOT NULL DEFAULT 0 CHECK (rows_published >= 0);
CREATE UNIQUE INDEX run_log_one_open ON etl.run_log (batch_id) WHERE status = 'running';

-- An upgrade may find a batch suspended between workers.
INSERT INTO etl.run_log (batch_id, started_at, rows_read, rows_rejected, rows_published, rows_loaded)
SELECT batch_id, started_at, rows_read, rows_rejected, rows_published, rows_loaded
FROM etl.batch_log WHERE status <> 'COMPLETED'
ON CONFLICT DO NOTHING;
