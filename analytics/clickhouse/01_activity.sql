SELECT product_id, count() AS movements
FROM dwh.fact_movement
WHERE day >= {start:Date} AND day < {end:Date}
GROUP BY product_id
ORDER BY movements DESC, product_id
LIMIT 10
