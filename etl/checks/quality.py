from psycopg import errors

from pipeline.clickhouse.client import query
from pipeline.clickhouse.writer import TABLES
from pipeline.extractor.queries import SOURCE_SQL
from pipeline.extractor.validation import Catalog


def check_constraints(db):
    cases = (
        ("UPDATE oltp.stock_line SET qty=NULL", errors.NotNullViolation),
        ("UPDATE oltp.stock_line SET product_id=999", errors.ForeignKeyViolation),
        ("UPDATE oltp.stock_line SET change_id=NULL", errors.NotNullViolation),
        ("UPDATE oltp.stock_line SET line_id=0", errors.CheckViolation),
        ("UPDATE oltp.stock_document SET occurred_at='infinity'", errors.CheckViolation),
        ("UPDATE oltp.stock_balance SET on_hand_qty=-1", errors.CheckViolation),
        ("UPDATE oltp.product_version SET valid_to=valid_from", errors.CheckViolation),
        ("UPDATE oltp.warehouse SET warehouse_code='duplicate'", errors.UniqueViolation),
        ("UPDATE oltp.product_version SET valid_to=NULL WHERE product_id=1", errors.ExclusionViolation),
    )
    for sql, violation in cases:
        try:
            with db.transaction(force_rollback=True):
                db.execute(sql)
        except violation:
            continue
        raise AssertionError(f"PostgreSQL принял {sql}")


def check_envelope(db):
    catalog = Catalog(db)
    row = db.execute(f"SELECT * FROM ({SOURCE_SQL['movements']}) m WHERE source_id=1").fetchone()
    row.update(source_table="movements", duplicate=True)
    assert set(catalog.validate(row)[0]) == {"DUPLICATE_ROW"}
    row.update(source_id=None, duplicate=False, payload={"document": "bad_header"})
    assert {"MISSING_METADATA", "INVALID_DOCUMENT"} <= catalog.validate(row)[0].keys()


def invalid_sources(db):
    expected = {
        "suppliers:1:12": {"INVALID_NAME", "INVALID_REFERENCE"},
        "warehouses:2:12": {"INVALID_NAME", "INVALID_REFERENCE"},
        "products:2:12": {"INVALID_NAME", "INVALID_PRODUCT", "INVALID_CATEGORY"},
    }
    cases = (
        ("NEG", "SHIPMENT", 1, None, None, 1, 1, -3, 10, {"INVALID_QTY"}),
        ("ZERO", "SHIPMENT", 1, None, None, 1, 1, 1, 0, {"INVALID_PRICE"}),
        ("NEGPRICE", "SHIPMENT", 1, None, None, 1, 1, 1, -1, {"INVALID_PRICE"}),
        ("NAN", "SHIPMENT", 1, None, None, 1, 1, 1, "NaN", {"INVALID_PRICE"}),
        ("NOPRICE", "SHIPMENT", 1, None, None, 1, 1, 1, None, {"INVALID_PRICE"}),
        ("LINE", "SHIPMENT", 1, None, None, 1, 0, 1, 10, {"INVALID_LINE_NO"}),
        ("  ", "SHIPMENT", 1, None, None, 1, 1, 1, 10, {"INVALID_DOCUMENT"}),
        ("KIND", "OTHER", None, None, None, 1, 1, 1, None, {"INVALID_KIND"}),
        ("IN", "RECEIPT", 1, 1, None, 1, 1, 1, 10, {"INVALID_ROLES"}),
        ("OUT", "SHIPMENT", None, 1, None, 1, 1, 1, 10, {"INVALID_ROLES"}),
        ("TRANSFER", "TRANSFER", 1, None, None, 1, 1, 1, 1, {"INVALID_ROLES", "INVALID_PRICE"}),
        ("SUPPLIER", "RECEIPT", None, 1, None, 1, 1, 1, 10, {"INVALID_ROLES"}),
        ("EXTRA", "SHIPMENT", 1, None, 1, 1, 1, 1, 10, {"INVALID_ROLES", "UNKNOWN_SUPPLIER"}),
        ("REF", "RECEIPT", None, 2, 1, 2, 1, 1, 10, {"UNKNOWN_WAREHOUSE", "UNKNOWN_SUPPLIER", "UNKNOWN_PRODUCT"}),
    )
    with db.transaction():
        db.execute("""
            UPDATE oltp.change_clock SET last_id=12;
            UPDATE oltp.supplier SET supplier_code='', name=' ', change_id=12, modified_at=clock_timestamp()
                WHERE supplier_id=1;
            UPDATE oltp.warehouse SET warehouse_code=' ', name='', change_id=12, modified_at=clock_timestamp()
                WHERE warehouse_id=2;
            INSERT INTO oltp.category(category_code,name,change_id) VALUES (' ', '', 12);
            UPDATE oltp.product SET sku=' ', change_id=12, modified_at=clock_timestamp() WHERE product_id=2;
            UPDATE oltp.product_version SET category_id=2, name=' ', change_id=12, modified_at=clock_timestamp()
                WHERE product_version_id=2;
        """)
        for no, kind, src, dst, supplier, product, pos, qty, price, codes in cases:
            row = db.execute("""
                WITH doc AS (
                    INSERT INTO oltp.stock_document
                        (document_no,kind,occurred_at,from_warehouse_id,to_warehouse_id,supplier_id,change_id)
                    VALUES (%s,%s,'2024-02-05',%s,%s,%s,12) RETURNING document_id
                )
                INSERT INTO oltp.stock_line(document_id,product_id,line_no,qty,unit_price,change_id)
                SELECT document_id,%s,%s,%s,%s::numeric,12 FROM doc RETURNING line_id
            """, (no, kind, src, dst, supplier, product, pos, qty, price)).fetchone()
            expected[f"movements:{row['line_id']}:12"] = codes
    return expected


def check_rejections(db, batch_id, expected):
    rows = db.execute("""
        SELECT e.event_id, e.status, q.error_code, q.error_message, q.payload=e.payload AS same_payload
        FROM stg.events e LEFT JOIN quarantine.rejected_rows q USING (batch_id,stg_id,source_table)
        WHERE e.batch_id=%s
    """, (batch_id,))
    actual = {}
    for row in rows:
        assert row["status"] == "REJECTED" and row["same_payload"] and row["error_message"].strip(), row
        actual.setdefault(row["event_id"], set()).add(row["error_code"])
    assert actual == expected, actual
    check_no_delivery(db, batch_id)
    print("quality", batch_id, "rejected", len(actual), "reasons", sum(map(len, actual.values())))


def check_no_delivery(db, batch_id):
    assert not db.execute("SELECT 1 FROM etl.delivery_receipts WHERE batch_id=%s", (batch_id,)).fetchone()
    for table, _ in TABLES.values():
        assert query(f"SELECT count() FROM dwh.{table}_versions WHERE batch_id='{batch_id}'") == "0"
        assert query(f"SELECT count() FROM dwh.{table} WHERE batch_id='{batch_id}'") == "0"


def repair_references(db):
    with db.transaction():
        db.execute("""
            UPDATE oltp.change_clock SET last_id=14;
            UPDATE oltp.supplier SET supplier_code='S', name='Поставщик 2', change_id=14, modified_at=clock_timestamp()
                WHERE supplier_id=1;
            UPDATE oltp.warehouse SET warehouse_code='B', name='Б', change_id=14, modified_at=clock_timestamp()
                WHERE warehouse_id=2;
            UPDATE oltp.category SET category_code='D', name='Категория 2', change_id=14, modified_at=clock_timestamp()
                WHERE category_id=2;
            UPDATE oltp.product SET sku='Q', change_id=14, modified_at=clock_timestamp() WHERE product_id=2;
            UPDATE oltp.product_version SET name='Другой', change_id=14, modified_at=clock_timestamp()
                WHERE product_version_id=2;
            UPDATE oltp.stock_document SET modified_at=clock_timestamp(), change_id=14 WHERE document_no='REF';
            INSERT INTO oltp.stock_balance(warehouse_id,product_id,on_hand_qty,change_id) VALUES (2,2,1,14);
        """)
