-- +goose Up
-- Keep the existing batch key and its foreign keys. stage is the last durable step.
ALTER TABLE etl.batch
    ADD COLUMN upper_bound timestamptz,
    ADD COLUMN lower_bounds jsonb,
    ADD COLUMN rows_read bigint NOT NULL DEFAULT 0,
    ADD COLUMN rows_rejected bigint NOT NULL DEFAULT 0,
    ADD COLUMN rows_published bigint NOT NULL DEFAULT 0,
    ADD COLUMN rows_loaded bigint NOT NULL DEFAULT 0,
    ADD COLUMN failed_stage text,
    ADD COLUMN error_message text,
    ADD CONSTRAINT async_stage CHECK (upper_bound IS NULL OR stage IN
        ('STARTED', 'VALIDATED', 'PUBLISHED', 'LOADED', 'COMPLETED')),
    ADD CONSTRAINT async_counts CHECK (rows_rejected BETWEEN 0 AND rows_read AND
        rows_published BETWEEN 0 AND rows_read - rows_rejected AND
        rows_loaded BETWEEN 0 AND rows_read - rows_rejected);
CREATE UNIQUE INDEX one_active_batch ON etl.batch ((true))
    WHERE upper_bound IS NOT NULL AND stage <> 'COMPLETED';

CREATE VIEW etl.batch_log AS
SELECT batch_id, mode, stage AS status, created_at AS started_at, finished_at,
       lower_bounds, upper_bound, low_id, high_id, rows_read, rows_rejected,
       rows_read - rows_rejected AS expected_events, rows_published, rows_loaded,
       failed_stage, error_message
FROM etl.batch WHERE upper_bound IS NOT NULL;

CREATE TABLE etl.watermarks (
    source_table text PRIMARY KEY,
    modified_before timestamptz NOT NULL DEFAULT '-infinity',
    change_id bigint NOT NULL DEFAULT 0,
    batch_id uuid REFERENCES etl.batch
);
INSERT INTO etl.watermarks (source_table) VALUES
    ('products'), ('suppliers'), ('warehouses'), ('movements');

CREATE TABLE stg.events (
    stg_id bigint GENERATED ALWAYS AS IDENTITY,
    source_table text NOT NULL,
    source_id bigint,
    source_modified_at timestamptz,
    version bigint,
    batch_id uuid NOT NULL REFERENCES etl.batch,
    extracted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','READY','REJECTED','PUBLISHED')),
    payload jsonb NOT NULL,
    product_sk bigint,
    event_id text GENERATED ALWAYS AS (source_table || ':' || source_id::text || ':' || version::text) STORED,
    PRIMARY KEY (source_table, stg_id)
) PARTITION BY LIST (source_table);
CREATE TABLE stg.products PARTITION OF stg.events FOR VALUES IN ('products');
CREATE TABLE stg.suppliers PARTITION OF stg.events FOR VALUES IN ('suppliers');
CREATE TABLE stg.warehouses PARTITION OF stg.events FOR VALUES IN ('warehouses');
CREATE TABLE stg.movements PARTITION OF stg.events FOR VALUES IN ('movements');
CREATE INDEX ON stg.events (batch_id, status, stg_id);
CREATE INDEX ON stg.events (batch_id, source_id, version);
CREATE UNIQUE INDEX ON stg.events (source_table, batch_id, event_id) WHERE status IN ('READY','PUBLISHED');

-- One independent copy per reason. No FK to short-lived staging rows.
CREATE SCHEMA quarantine;
ALTER TABLE etl.quarantine SET SCHEMA quarantine;
ALTER TABLE quarantine.quarantine RENAME TO rejected_rows;
ALTER TABLE quarantine.rejected_rows RENAME COLUMN raw_no TO stg_id;
ALTER TABLE quarantine.rejected_rows RENAME COLUMN entity TO source_table;
ALTER TABLE quarantine.rejected_rows RENAME COLUMN reason_code TO error_code;
ALTER TABLE quarantine.rejected_rows RENAME COLUMN reason_detail TO error_message;
ALTER TABLE quarantine.rejected_rows RENAME COLUMN detected_at TO rejected_at;
ALTER TABLE quarantine.rejected_rows ADD COLUMN resolved_at timestamptz;
CREATE INDEX ON quarantine.rejected_rows (source_table, source_id) WHERE resolved_at IS NULL;
CREATE VIEW etl.quarantine AS
SELECT batch_id, stg_id AS raw_no, error_code AS reason_code, source_table AS entity,
       source_id, payload, error_message AS reason_detail, rejected_at AS detected_at
FROM quarantine.rejected_rows;

CREATE TABLE etl.delivery_receipts (
    batch_id uuid NOT NULL REFERENCES etl.batch,
    event_id text NOT NULL,
    source_table text NOT NULL,
    source_id bigint NOT NULL,
    version bigint NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    reference_data jsonb,
    PRIMARY KEY (batch_id, event_id)
);
CREATE INDEX ON etl.delivery_receipts (source_table, source_id, version DESC);

-- The four streams are projections of the actual OLTP tables. Keep original
-- column names, including the header and the product/category behind each row.
CREATE VIEW etl.source_products AS
SELECT v.product_version_id AS source_id,
       greatest(v.modified_at, p.modified_at, c.modified_at) AS source_modified_at,
       greatest(v.change_id, p.change_id, c.change_id) AS version,
       to_jsonb(v) || jsonb_build_object('product', to_jsonb(p), 'category', to_jsonb(c)) AS payload
FROM oltp.product_version v JOIN oltp.product p USING (product_id)
JOIN oltp.category c USING (category_id);

CREATE VIEW etl.source_suppliers AS
SELECT supplier_id AS source_id, modified_at AS source_modified_at, change_id AS version,
       to_jsonb(s) AS payload FROM oltp.supplier s;

CREATE VIEW etl.source_warehouses AS
SELECT warehouse_id AS source_id, modified_at AS source_modified_at, change_id AS version,
       to_jsonb(w) AS payload FROM oltp.warehouse w;

CREATE VIEW etl.source_movements AS
SELECT l.line_id AS source_id, greatest(l.modified_at, d.modified_at) AS source_modified_at,
       greatest(l.change_id, d.change_id) AS version,
       to_jsonb(l) || jsonb_build_object('document', to_jsonb(d)) AS payload
FROM oltp.stock_line l JOIN oltp.stock_document d USING (document_id);

-- Minimal signed-ledger inputs for availability checks on old corrections.
-- One accepted version per line, retained independently of the raw JSON.
CREATE TABLE etl.movement_state (
    movement_id bigint PRIMARY KEY,
    occurred_at timestamptz NOT NULL,
    product_id bigint NOT NULL,
    from_id bigint,
    to_id bigint,
    qty integer NOT NULL
);

CREATE VIEW etl.staged_movements AS
SELECT batch_id, stg_id, status, source_id AS movement_id,
       (payload #>> '{document,occurred_at}')::timestamptz AS occurred_at,
       (payload ->> 'product_id')::bigint AS product_id,
       (payload #>> '{document,from_warehouse_id}')::bigint AS from_id,
       (payload #>> '{document,to_warehouse_id}')::bigint AS to_id,
       (payload ->> 'qty')::integer AS qty
FROM stg.movements WHERE status IN ('READY', 'PUBLISHED');
