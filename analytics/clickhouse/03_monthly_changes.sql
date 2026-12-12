WITH months AS (
    SELECT DISTINCT toStartOfMonth(day) AS month_start FROM dwh.dim_date
    WHERE day >= {start:Date} AND day < {end:Date}
), totals AS (
    SELECT toStartOfMonth(day) AS month_start,
           sum(receipt_qty) AS received, sum(shipment_qty) AS shipped
    FROM mart.daily_turnover
    WHERE day >= {start:Date} AND day < {end:Date}
    GROUP BY month_start
), series AS (
    SELECT m.month_start AS month_start, toInt64(ifNull(t.received, 0)) AS receipts,
           toInt64(ifNull(t.shipped, 0)) AS shipments
    FROM months m LEFT JOIN totals t USING (month_start)
)
SELECT month_start, receipts, shipments,
       receipts - lag(toNullable(receipts)) OVER w AS receipt_delta,
       shipments - lag(toNullable(shipments)) OVER w AS shipment_delta
FROM series WINDOW w AS (ORDER BY month_start)
ORDER BY month_start
