SELECT v.product_version_id AS source_id,
       greatest(v.modified_at, p.modified_at, c.modified_at) AS source_modified_at,
       greatest(v.change_id, p.change_id, c.change_id) AS version,
       to_jsonb(v) || jsonb_build_object('product', to_jsonb(p), 'category', to_jsonb(c)) AS payload
FROM oltp.product_version v JOIN oltp.product p USING (product_id)
JOIN oltp.category c USING (category_id)
