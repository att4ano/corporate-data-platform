WITH products AS (
    SELECT DISTINCT product_id FROM dwh.dim_product
    WHERE valid_from < toDateTime({end:Date}, 'Europe/Moscow')
      AND (valid_to IS NULL OR valid_to > toDateTime({start:Date}, 'Europe/Moscow'))
), totals AS (
    SELECT product_id, sum(turnover_amount) AS amount
    FROM mart.daily_turnover
    WHERE day >= {start:Date} AND day < {end:Date}
    GROUP BY product_id
)
SELECT p.product_id AS product_id, ifNull(t.amount, 0) AS rub
FROM products p LEFT JOIN totals t USING (product_id)
ORDER BY rub, product_id
LIMIT 10
