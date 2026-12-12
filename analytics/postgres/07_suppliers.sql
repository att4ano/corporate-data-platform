SELECT f.supplier_id, s.name AS supplier, sum(f.qty) AS units, sum(f.qty * f.unit_price) AS rub
FROM oltp.v_stock_movement f JOIN oltp.supplier s USING (supplier_id)
WHERE f.kind = 'RECEIPT'
  AND f.occurred_at >= (%(start)s::timestamp AT TIME ZONE 'Europe/Moscow')
  AND f.occurred_at < (%(end)s::timestamp AT TIME ZONE 'Europe/Moscow')
GROUP BY f.supplier_id, s.name
ORDER BY f.supplier_id
