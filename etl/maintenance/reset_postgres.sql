BEGIN;
SET LOCAL lock_timeout = '3s';
DO $$
DECLARE
    worker text;
BEGIN
    IF NOT pg_try_advisory_xact_lock(714025, 1) THEN
        RAISE EXCEPTION 'Генератор ещё работает';
    END IF;
    FOREACH worker IN ARRAY ARRAY['extractor', 'publisher', 'consumer'] LOOP
        IF NOT pg_try_advisory_xact_lock(714025, hashtext(worker)) THEN
            RAISE EXCEPTION 'Перед очисткой остановите процесс %', worker;
        END IF;
    END LOOP;
END $$;

TRUNCATE
    generator.run,
    oltp.stock_balance, oltp.stock_line, oltp.stock_document,
    oltp.product_version, oltp.product, oltp.category, oltp.warehouse, oltp.supplier,
    stg.events, stg.record_check, stg.raw_record, stg.balance_check,
    quarantine.rejected_rows,
    etl.movement_state, etl.delivery_receipts, etl.run_log,
    etl.checkpoint, etl.watermarks, etl.batch
RESTART IDENTITY;

UPDATE oltp.change_clock SET last_id = 0;
INSERT INTO etl.checkpoint (pipeline_name) VALUES ('warehouse');
INSERT INTO etl.watermarks (source_table) VALUES
    ('products'), ('suppliers'), ('warehouses'), ('movements');
SELECT 'ready';
