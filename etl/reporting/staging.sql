\pset null 'NULL'
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;

SELECT (
    SELECT batch_id FROM etl.batch
    WHERE upper_bound IS NOT NULL
    ORDER BY created_at DESC LIMIT 1
) AS batch_id \gset

\if :{?batch_id}
\echo Последняя партия ETL :batch_id
SELECT source_table, count(*) AS total,
       count(*) FILTER (WHERE status = 'PENDING') AS pending,
       count(*) FILTER (WHERE status = 'READY') AS ready,
       count(*) FILTER (WHERE status = 'REJECTED') AS rejected,
       count(*) FILTER (WHERE status = 'PUBLISHED') AS published
FROM stg.events
WHERE batch_id = :'batch_id'
GROUP BY source_table
ORDER BY source_table;

SELECT :ROW_COUNT = 0 AS empty_batch \gset
\if :empty_batch
\echo В последней партии нет строк staging. При повторном запуске без изменений это ожидаемо.
\else
\echo Примеры движений из stg.movements по каждому статусу
SELECT s.status, m.source_id AS movement_id, m.event_id,
       m.payload #>> '{document,kind}' AS kind,
       m.payload->>'product_id' AS product_id, m.payload->>'line_no' AS line_no,
       m.payload->>'qty' AS qty, m.payload->>'unit_price' AS price
FROM (VALUES ('READY'), ('REJECTED'), ('PUBLISHED'), ('PENDING')) AS s(status)
CROSS JOIN LATERAL (
    SELECT source_id, event_id, payload, stg_id
    FROM stg.movements
    WHERE batch_id = :'batch_id' AND status = s.status
    ORDER BY stg_id
    LIMIT :'sample_limit'::integer
) AS m
ORDER BY s.status, m.stg_id;
\endif
\else
\echo В staging пока нет партий. После генерации данных выполните make extractor.
\endif

COMMIT;
