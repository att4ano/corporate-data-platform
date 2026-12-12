INSERT INTO mart.daily_turnover_next
    (day, warehouse_sk, product_id, receipt_qty, shipment_qty, transfer_in_qty, transfer_out_qty,
     receipt_amount, shipment_amount, movement_count)
SELECT day, wh, product_id,
       sumIf(qty, kind = 'RECEIPT'), sumIf(qty, kind = 'SHIPMENT'),
       sumIf(qty, kind = 'TRANSFER' AND wh = to_warehouse_sk),
       sumIf(qty, kind = 'TRANSFER' AND wh = from_warehouse_sk),
       sumIf(ifNull(amount, 0), kind = 'RECEIPT'),
       sumIf(ifNull(amount, 0), kind = 'SHIPMENT'), count()
FROM dwh.fact_movement_next
ARRAY JOIN [from_warehouse_sk, to_warehouse_sk] AS wh
WHERE wh != 0
GROUP BY day, wh, product_id
