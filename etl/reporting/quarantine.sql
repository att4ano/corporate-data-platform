SELECT source_table, source_id, payload->>'line_no' AS line_no,
       payload->>'qty' AS qty, payload->>'unit_price' AS price,
       error_code, error_message
FROM quarantine.rejected_rows
WHERE resolved_at IS NULL
ORDER BY rejected_at DESC, stg_id, error_code
LIMIT 20;
