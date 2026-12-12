-- Only IDs enter the union. Header changes apply to all lines, including old ones.
SELECT l.line_id
FROM oltp.stock_line l
WHERE l.change_id > %(low)s AND l.change_id <= %(high)s AND l.line_id > %(after)s
UNION
SELECT l.line_id
FROM oltp.stock_document d
-- Keep the indexed lookup per changed header. Without the subquery boundary
-- PostgreSQL can hash the headers and scan every historical line.
CROSS JOIN LATERAL (
    SELECT line_id FROM oltp.stock_line
    WHERE document_id = d.document_id AND line_id > %(after)s
    OFFSET 0
) l
WHERE d.change_id > %(low)s AND d.change_id <= %(high)s
ORDER BY line_id
