DELETE FROM stg.events s USING etl.batch_log b
WHERE s.batch_id = b.batch_id AND b.status = 'COMPLETED'
  AND b.finished_at < clock_timestamp() - interval '30 days';
