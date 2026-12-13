DELETE FROM stg.events s USING etl.batch b
WHERE s.batch_id = b.batch_id AND b.upper_bound IS NOT NULL AND b.stage = 'COMPLETED'
  AND b.finished_at < clock_timestamp() - interval '30 days';
