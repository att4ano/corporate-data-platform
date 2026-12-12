WITH prices AS (
    SELECT day, product_id, occurred_at, movement_id, unit_price,
           lag(unit_price) OVER (PARTITION BY product_id ORDER BY occurred_at, movement_id) AS previous
    FROM dwh.fact_movement
    WHERE kind = 'RECEIPT' AND product_id = {product:UInt64} AND day < {end:Date}
)
SELECT product_id, occurred_at, movement_id, unit_price, previous, unit_price - previous AS change_rub
FROM prices WHERE day >= {start:Date}
ORDER BY occurred_at, movement_id
