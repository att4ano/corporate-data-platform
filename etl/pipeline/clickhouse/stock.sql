INSERT INTO mart.daily_stock_next
WITH
    pair_starts AS
    (
        SELECT warehouse_sk, product_id, min(day) AS first_day
        FROM mart.daily_turnover_next
        GROUP BY warehouse_sk, product_id
    ),
    report_days AS
    (
        SELECT day
        FROM dwh.dim_date
        WHERE day BETWEEN (SELECT minOrNull(day) FROM mart.daily_turnover_next)
                      AND (SELECT maxOrNull(day) FROM dwh.fact_movement_next)
    ),
    calendar AS
    (
        SELECT p.warehouse_sk AS warehouse_sk, p.product_id AS product_id, d.day AS day
        FROM pair_starts AS p
        CROSS JOIN report_days AS d
        WHERE d.day >= p.first_day
    ),
    daily_changes AS
    (
        SELECT
            c.day AS day,
            c.warehouse_sk AS warehouse_sk,
            c.product_id AS product_id,
            ifNull(t.shipment_qty, 0) AS shipment_qty,
            toInt64(ifNull(t.receipt_qty, 0)) + toInt64(ifNull(t.transfer_in_qty, 0))
                - toInt64(ifNull(t.shipment_qty, 0)) - toInt64(ifNull(t.transfer_out_qty, 0)) AS delta_qty
        FROM calendar AS c
        LEFT JOIN mart.daily_turnover_next AS t
            ON c.warehouse_sk = t.warehouse_sk AND c.product_id = t.product_id AND c.day = t.day
    ),
    balances AS
    (
        SELECT
            day, warehouse_sk, product_id, shipment_qty, delta_qty,
            sum(delta_qty) OVER (
                PARTITION BY warehouse_sk, product_id ORDER BY day
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS closing_qty
        FROM daily_changes
    )
SELECT
    day, warehouse_sk, product_id, shipment_qty, delta_qty,
    closing_qty - delta_qty AS opening_qty,
    closing_qty
FROM balances
