-- +goose NO TRANSACTION
-- +goose Up
ALTER TABLE dwh.dim_product ADD COLUMN IF NOT EXISTS event_id String,
    ADD COLUMN IF NOT EXISTS batch_id UUID;
ALTER TABLE dwh.dim_supplier ADD COLUMN IF NOT EXISTS event_id String,
    ADD COLUMN IF NOT EXISTS batch_id UUID;
ALTER TABLE dwh.dim_warehouse ADD COLUMN IF NOT EXISTS event_id String,
    ADD COLUMN IF NOT EXISTS batch_id UUID;
ALTER TABLE dwh.fact_movement ADD COLUMN IF NOT EXISTS event_id String;

-- Kafka retries append versions here. The public tables are only exchanged
-- after all topics have been acknowledged for the batch.
CREATE TABLE IF NOT EXISTS dwh.dim_product_versions AS dwh.dim_product
ENGINE = MergeTree ORDER BY (batch_id, product_sk, source_change_id);
CREATE TABLE IF NOT EXISTS dwh.dim_supplier_versions AS dwh.dim_supplier
ENGINE = MergeTree ORDER BY (batch_id, supplier_sk, source_change_id);
CREATE TABLE IF NOT EXISTS dwh.dim_warehouse_versions AS dwh.dim_warehouse
ENGINE = MergeTree ORDER BY (batch_id, warehouse_sk, source_change_id);
CREATE TABLE IF NOT EXISTS dwh.fact_movement_versions AS dwh.fact_movement
ENGINE = MergeTree ORDER BY (batch_id, movement_id, source_change_id);

CREATE TABLE IF NOT EXISTS dwh.dim_product_next AS dwh.dim_product;
CREATE TABLE IF NOT EXISTS dwh.dim_supplier_next AS dwh.dim_supplier;
CREATE TABLE IF NOT EXISTS dwh.dim_warehouse_next AS dwh.dim_warehouse;
CREATE TABLE IF NOT EXISTS dwh.fact_movement_next AS dwh.fact_movement;
CREATE TABLE IF NOT EXISTS mart.daily_turnover_next AS mart.daily_turnover;
