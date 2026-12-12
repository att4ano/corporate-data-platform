SELECT f.supplier_sk AS supplier_id, s.name AS supplier, sum(f.qty) AS units, sum(f.amount) AS rub
FROM dwh.fact_movement f
INNER JOIN dwh.dim_supplier s ON f.supplier_sk = s.supplier_sk
WHERE f.kind = 'RECEIPT' AND f.day >= {start:Date} AND f.day < {end:Date}
GROUP BY f.supplier_sk, s.name
ORDER BY supplier_id
