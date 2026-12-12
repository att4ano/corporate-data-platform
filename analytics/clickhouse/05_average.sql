SELECT kind, round(toDecimal64(avg(qty), 8), 2) AS avg_qty
FROM dwh.fact_movement
WHERE day >= {start:Date} AND day < {end:Date}
GROUP BY kind
ORDER BY kind
