SELECT stg_id, status, source_id AS movement_id,
       (payload #>> '{document,occurred_at}')::timestamptz AS occurred_at,
       (payload ->> 'product_id')::bigint AS product_id,
       (payload #>> '{document,from_warehouse_id}')::bigint AS from_id,
       (payload #>> '{document,to_warehouse_id}')::bigint AS to_id,
       (payload ->> 'qty')::integer AS qty
FROM stg.movements WHERE batch_id=%s AND status IN ('READY', 'PUBLISHED')
