-- +goose NO TRANSACTION
-- +goose Up
CREATE TABLE IF NOT EXISTS dwh.fact_movement
(
    movement_id UInt64,
    document_id UInt64,
    document_no String,
    line_no UInt32,
    occurred_at DateTime64(6, 'UTC'),
    day Date DEFAULT toDate(occurred_at, 'Europe/Moscow'),
    kind LowCardinality(String),
    product_sk UInt64,
    product_id UInt64,
    from_warehouse_sk UInt64,
    to_warehouse_sk UInt64,
    supplier_sk UInt64,
    qty UInt32,
    unit_price Nullable(Decimal(18, 2)),
    amount Nullable(Decimal(38, 2)) DEFAULT toDecimal128(qty, 0) * unit_price,
    source_change_id UInt64,
    batch_id UUID
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (day, product_id, kind, movement_id);
