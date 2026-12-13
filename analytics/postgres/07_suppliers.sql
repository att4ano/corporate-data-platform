SELECT d.supplier_id, s.name AS supplier, sum(l.qty) AS units, sum(l.qty * l.unit_price) AS rub
FROM oltp.stock_document d
JOIN oltp.stock_line l USING (document_id)
JOIN oltp.supplier s USING (supplier_id)
WHERE d.kind = 'RECEIPT'
  AND d.occurred_at >= (%(start)s::timestamp AT TIME ZONE 'Europe/Moscow')
  AND d.occurred_at < (%(end)s::timestamp AT TIME ZONE 'Europe/Moscow')
GROUP BY d.supplier_id, s.name
ORDER BY d.supplier_id
