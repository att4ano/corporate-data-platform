SELECT warehouse_id AS source_id, modified_at AS source_modified_at, change_id AS version,
       to_jsonb(w) AS payload FROM oltp.warehouse w
