WITH monthly AS (
    SELECT toYear(day) AS yr, toMonth(day) AS month_no, sum(shipment_qty) AS units
    FROM mart.daily_turnover
    WHERE day >= {start:Date} AND day < {end:Date}
    GROUP BY yr, month_no
)
SELECT month_no, yr, units, rank() OVER (PARTITION BY yr ORDER BY units DESC) AS annual_rank
FROM monthly
ORDER BY month_no, yr
