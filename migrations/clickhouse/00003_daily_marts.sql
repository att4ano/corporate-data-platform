-- +goose NO TRANSACTION
-- +goose Up
CREATE DATABASE IF NOT EXISTS mart ENGINE = Atomic;

CREATE TABLE IF NOT EXISTS mart.daily_turnover
(
    day Date,
    warehouse_sk UInt64,
    product_id UInt64,
    receipt_qty UInt64,
    shipment_qty UInt64,
    transfer_in_qty UInt64,
    transfer_out_qty UInt64,
    receipt_amount Decimal(38, 2),
    shipment_amount Decimal(38, 2),
    turnover_amount Decimal(38, 2) DEFAULT receipt_amount + shipment_amount,
    avg_receipt_price Nullable(Decimal(18, 2))
        DEFAULT round(toDecimal256(receipt_amount, 3) / nullIf(receipt_qty, 0), 2),
    avg_shipment_price Nullable(Decimal(18, 2))
        DEFAULT round(toDecimal256(shipment_amount, 3) / nullIf(shipment_qty, 0), 2),
    movement_count UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (warehouse_sk, product_id, day);

CREATE VIEW IF NOT EXISTS mart.daily_stock AS
WITH
    pair_starts AS
    (
        SELECT warehouse_sk, product_id, min(day) AS first_day
        FROM mart.daily_turnover
        GROUP BY warehouse_sk, product_id
    ),
    report_days AS
    (
        SELECT day
        FROM dwh.dim_date
        WHERE day BETWEEN (SELECT minOrNull(day) FROM mart.daily_turnover)
                      AND (SELECT maxOrNull(day) FROM dwh.fact_movement)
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
        LEFT JOIN mart.daily_turnover AS t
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
FROM balances;
