WITH demand AS (
    SELECT day, warehouse_sk, product_id, closing_qty, count() OVER w AS days,
           avg(shipment_qty) OVER w AS rate
    FROM mart.daily_stock
    WHERE warehouse_sk = {warehouse:UInt64}
      AND day BETWEEN subtractDays({as_of:Date}, 6) AND {as_of:Date}
    WINDOW w AS (PARTITION BY warehouse_sk, product_id ORDER BY day
                 ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
)
SELECT day, warehouse_sk, product_id, closing_qty, round(rate, 2) AS per_day,
       round(closing_qty / nullIf(rate, 0), 2) AS days_left
FROM demand
WHERE day = {as_of:Date} AND days = 7 AND rate > 0 AND closing_qty < 3 * rate
ORDER BY days_left, product_id
