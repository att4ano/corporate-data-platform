WITH movement_ids AS (
    SELECT line_id FROM oltp.stock_line WHERE change_id <= 0
    UNION
    SELECT l.line_id FROM oltp.stock_document d JOIN oltp.stock_line l USING (document_id)
    WHERE d.change_id <= 0
), product_ids AS (
    SELECT product_version_id FROM oltp.product_version WHERE change_id <= 0
    UNION
    SELECT v.product_version_id FROM oltp.product p JOIN oltp.product_version v USING (product_id)
    WHERE p.change_id <= 0
    UNION
    SELECT v.product_version_id FROM oltp.category c JOIN oltp.product_version v USING (category_id)
    WHERE c.change_id <= 0
), candidates AS (
    SELECT 'movements' AS source_table, s.*
    FROM movement_ids i JOIN ({movements}) s ON s.source_id = i.line_id
    UNION ALL
    SELECT 'products', s.*
    FROM product_ids i JOIN ({products}) s ON s.source_id = i.product_version_id
    UNION ALL
    SELECT 'warehouses', s.* FROM ({warehouses}) s WHERE version <= 0
    UNION ALL
    SELECT 'suppliers', s.* FROM ({suppliers}) s WHERE version <= 0
    UNION ALL
    SELECT 'stock_balance', warehouse_id, modified_at, change_id, to_jsonb(b)
    FROM oltp.stock_balance b WHERE change_id <= 0
    UNION ALL
    SELECT 'stock_document', document_id, modified_at, change_id, to_jsonb(d)
    FROM oltp.stock_document d WHERE change_id <= 0
      AND NOT EXISTS (SELECT FROM oltp.stock_line l WHERE l.document_id=d.document_id)
    UNION ALL
    SELECT 'product', product_id, modified_at, change_id, to_jsonb(p)
    FROM oltp.product p WHERE change_id <= 0
      AND NOT EXISTS (SELECT FROM oltp.product_version v WHERE v.product_id=p.product_id)
    UNION ALL
    SELECT 'category', category_id, modified_at, change_id, to_jsonb(c)
    FROM oltp.category c WHERE change_id <= 0
      AND NOT EXISTS (SELECT FROM oltp.product_version v WHERE v.category_id=c.category_id)
), resolved AS (
    UPDATE quarantine.rejected_rows q SET resolved_at=clock_timestamp()
    WHERE q.resolved_at IS NULL AND q.source_table=ANY(%(standalone)s)
      AND NOT EXISTS (
          SELECT FROM candidates c WHERE c.source_table=q.source_table AND c.source_id=q.source_id
            AND (c.source_table <> 'stock_balance' OR c.payload->'product_id'=q.payload->'product_id')
      )
)
INSERT INTO stg.events (batch_id, source_table, source_id, source_modified_at, version, payload)
SELECT b.batch_id, c.source_table, c.source_id, c.source_modified_at, c.version, c.payload
FROM candidates c JOIN etl.batch b ON b.batch_id=%(batch)s
WHERE c.source_modified_at < b.upper_bound AND c.version <= b.high_id
  AND NOT EXISTS (
      SELECT FROM stg.events e WHERE e.batch_id=b.batch_id
        AND e.source_table=c.source_table AND e.source_id=c.source_id
  )
  AND NOT EXISTS (
      SELECT FROM quarantine.rejected_rows q
      WHERE q.resolved_at IS NULL AND q.error_code='INVALID_CHANGE_ID'
        AND q.source_table=c.source_table AND q.source_id=c.source_id AND q.payload=c.payload
  )
