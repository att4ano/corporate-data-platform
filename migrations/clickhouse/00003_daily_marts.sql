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

CREATE TABLE IF NOT EXISTS mart.daily_stock
(
    day Date,
    warehouse_sk UInt64,
    product_id UInt64,
    shipment_qty UInt64,
    delta_qty Int64,
    opening_qty Int64,
    closing_qty Int64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (warehouse_sk, product_id, day);
