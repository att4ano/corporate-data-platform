SELECT l.line_id AS source_id, greatest(l.modified_at, d.modified_at) AS source_modified_at,
       greatest(l.change_id, d.change_id) AS version,
       to_jsonb(l) || jsonb_build_object('document', to_jsonb(d)) AS payload
FROM oltp.stock_line l JOIN oltp.stock_document d USING (document_id)
