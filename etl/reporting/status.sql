SELECT b.batch_id, b.stage AS status,
       (SELECT count(*) FROM etl.run_log r WHERE r.batch_id = b.batch_id) AS attempts,
       b.rows_read, b.rows_rejected, b.rows_published, b.rows_loaded,
       b.failed_stage, b.error_message
FROM etl.batch b
WHERE b.upper_bound IS NOT NULL
ORDER BY b.created_at DESC
LIMIT 10;
