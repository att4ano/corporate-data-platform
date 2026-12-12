WITH months AS (
    SELECT DISTINCT toStartOfMonth(day) AS month_start FROM dwh.dim_date
    WHERE day >= {start:Date} AND day < {end:Date}
), shipments AS (
    SELECT toStartOfMonth(day) AS month_start, warehouse_sk, sum(shipment_qty) AS shipped
    FROM mart.daily_turnover
    WHERE day >= {start:Date} AND day < {end:Date}
    GROUP BY month_start, warehouse_sk
), monthly AS (
    SELECT m.month_start AS month_start, w.warehouse_sk AS warehouse_sk, ifNull(s.shipped, 0) AS units
    FROM months m CROSS JOIN dwh.dim_warehouse w
    LEFT JOIN shipments s ON m.month_start = s.month_start AND w.warehouse_sk = s.warehouse_sk
    WHERE w.warehouse_sk != 0
)
SELECT month_start, warehouse_sk, units,
       round(100 * units / nullIf(sum(units) OVER (PARTITION BY month_start), 0), 2) AS share_pct
FROM monthly
ORDER BY month_start, warehouse_sk
