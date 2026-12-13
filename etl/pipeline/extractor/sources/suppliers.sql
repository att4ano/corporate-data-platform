SELECT supplier_id AS source_id, modified_at AS source_modified_at, change_id AS version,
       to_jsonb(s) AS payload FROM oltp.supplier s
