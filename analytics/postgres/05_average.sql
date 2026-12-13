SELECT kind, round(avg(qty), 2) AS avg_qty
FROM oltp.stock_document JOIN oltp.stock_line USING (document_id)
WHERE occurred_at >= (%(start)s::timestamp AT TIME ZONE 'Europe/Moscow')
  AND occurred_at < (%(end)s::timestamp AT TIME ZONE 'Europe/Moscow')
GROUP BY kind
ORDER BY kind
