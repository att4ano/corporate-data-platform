-- +goose NO TRANSACTION
-- +goose Up
CREATE DATABASE IF NOT EXISTS dwh ENGINE = Atomic;

CREATE TABLE IF NOT EXISTS dwh.dim_product
(
    product_sk UInt64,
    product_id UInt64,
    sku String,
    product_name String,
    category_code String,
    category_name String,
    valid_from DateTime64(6, 'UTC'),
    valid_to Nullable(DateTime64(6, 'UTC')),
    source_change_id UInt64
)
ENGINE = MergeTree
ORDER BY product_sk;

CREATE TABLE IF NOT EXISTS dwh.dim_supplier
(
    supplier_sk UInt64,
    supplier_code String,
    name String,
    source_change_id UInt64
)
ENGINE = MergeTree
ORDER BY supplier_sk;

CREATE TABLE IF NOT EXISTS dwh.dim_warehouse
(
    warehouse_sk UInt64,
    warehouse_code String,
    name String,
    source_change_id UInt64
)
ENGINE = MergeTree
ORDER BY warehouse_sk;

CREATE TABLE IF NOT EXISTS dwh.dim_date
(
    day Date,
    year UInt16,
    quarter UInt8,
    month UInt8,
    iso_week_start Date32,
    day_of_week UInt8
)
ENGINE = MergeTree
ORDER BY day;

CREATE TABLE IF NOT EXISTS dwh.dim_movement_type
(
    kind LowCardinality(String),
    name String
)
ENGINE = MergeTree
ORDER BY kind;

INSERT INTO dwh.dim_supplier (supplier_sk, supplier_code, name, source_change_id)
SELECT 0, 'N/A', 'Не применимо', 0
WHERE 0 NOT IN (SELECT supplier_sk FROM dwh.dim_supplier);

INSERT INTO dwh.dim_warehouse (warehouse_sk, warehouse_code, name, source_change_id)
SELECT 0, 'N/A', 'Не применимо', 0
WHERE 0 NOT IN (SELECT warehouse_sk FROM dwh.dim_warehouse);

INSERT INTO dwh.dim_movement_type (kind, name)
SELECT kind, name
FROM values('kind String, name String',
    ('RECEIPT', 'Поступление'),
    ('SHIPMENT', 'Отгрузка'),
    ('TRANSFER', 'Перемещение')
)
WHERE kind NOT IN (SELECT kind FROM dwh.dim_movement_type);

-- Date хранит номер дня от 0 до 65535. Для 1970-01-01 ISO-неделя началась в 1969 году.
INSERT INTO dwh.dim_date (day, year, quarter, month, iso_week_start, day_of_week)
SELECT
    day,
    toYear(day),
    toQuarter(day),
    toMonth(day),
    subtractDays(toDate32(day), toDayOfWeek(day) - 1),
    toDayOfWeek(day)
FROM (SELECT toDate(toUInt16(number)) AS day FROM numbers(65536))
WHERE day NOT IN (SELECT day FROM dwh.dim_date);
