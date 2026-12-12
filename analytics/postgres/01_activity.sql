SELECT product_id, count(*) AS movements
FROM oltp.v_stock_movement
WHERE occurred_at >= (%(start)s::timestamp AT TIME ZONE 'Europe/Moscow')
  AND occurred_at < (%(end)s::timestamp AT TIME ZONE 'Europe/Moscow')
GROUP BY product_id
ORDER BY movements DESC, product_id
LIMIT 10
