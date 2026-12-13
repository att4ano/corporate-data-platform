import os
import subprocess
import sys
from pathlib import Path

import orjson
from confluent_kafka import Consumer, Producer, TopicPartition

from checks.quality import (
    check_constraints, check_envelope, check_no_delivery, check_rejections, invalid_sources, repair_references,
)
from checks.reconciliation import compare, unique_keys
from pipeline.clickhouse.client import query
from pipeline.config import BROKERS, TOPICS
from reporting.validation import audit


def worker(name, failure="", size=3):
    result = subprocess.run([sys.executable, Path(__file__).resolve().parents[1] / "run.py", name, "--once", "--size", str(size)],
                            env={**os.environ, "ETL_FAIL_AFTER": failure}, timeout=90,
                            stderr=subprocess.PIPE, text=True)
    if failure:
        assert result.returncode and f"ETL_FAIL_AFTER={failure}" in result.stderr, result.stderr
    elif result.returncode:
        raise RuntimeError(result.stderr)


def last(db):
    return db.execute("""
        SELECT * FROM etl.batch WHERE upper_bound IS NOT NULL ORDER BY created_at DESC LIMIT 1
    """).fetchone()


def check_schema(db):
    views = db.execute("""
        SELECT schemaname, viewname FROM pg_views
        WHERE schemaname IN ('oltp', 'stg', 'etl', 'quarantine')
    """).fetchall()
    assert not views, views
    assert query("SELECT count() FROM system.tables WHERE database IN ('dwh','mart') AND engine LIKE '%View'") == "0"
    assert query("""
        SELECT count() FROM system.tables WHERE database='mart' AND engine='MergeTree'
          AND name IN ('daily_stock','daily_stock_next')
    """) == "2"


def complete(db, read, rejected=0):
    b = last(db)
    assert b["stage"] == "COMPLETED" and b["rows_read"] == read, b
    assert b["rows_rejected"] == rejected and b["rows_published"] == b["rows_loaded"] == read - rejected, b
    assert db.execute("SELECT count(*) n FROM etl.watermarks WHERE batch_id=%s", (b["batch_id"],)).fetchone()["n"] == 4
    runs = db.execute("""
        SELECT * FROM etl.run_log WHERE batch_id=%s ORDER BY run_id
    """, (b["batch_id"],)).fetchall()
    assert runs and all(r["finished_at"] >= r["started_at"] for r in runs), runs
    assert all(r["status"] == "failed" and r["error_message"] and r["failed_stage"] for r in runs[:-1])
    assert runs[-1]["status"] == "success"
    assert all(runs[-1][field] == b[field] for field in ("rows_read", "rows_rejected", "rows_loaded", "rows_published"))
    if len(runs) > 1:
        print("attempts", b["batch_id"], [(r["run_id"], r["status"], r["failed_stage"], r["error_message"],
                                          r["rows_read"], r["rows_loaded"]) for r in runs])


def pipeline(db, read, rejected=0):
    for name in ("extractor", "publisher", "consumer"):
        worker(name)
    complete(db, read, rejected)


def offset_ranges(source="movements"):
    client = Consumer({"bootstrap.servers": BROKERS, "group.id": "verification", "enable.auto.commit": False})
    try:
        topic = TOPICS[source]
        return {p: client.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                for p in client.list_topics(topic, timeout=10).topics[topic].partitions}
    finally:
        client.close()


def replay_correction():
    topic = TOPICS["movements"]
    reader = Consumer({"bootstrap.servers": BROKERS, "group.id": "verification", "enable.auto.commit": False})
    versions = {}
    try:
        for partition, (start, end) in offset_ranges().items():
            reader.assign([TopicPartition(topic, partition, start)])
            for _ in range(start, end):
                msg = reader.poll(5)
                assert msg is not None and not msg.error()
                if msg.key() == b"2":
                    versions[orjson.loads(msg.value())["version"]] = msg.value()
    finally:
        reader.close()
    producer = Producer({"bootstrap.servers": BROKERS})
    for version, op in [(3, "UPDATE"), (2, "INSERT")]:
        assert orjson.loads(versions[version])["operation"] == op
        producer.produce(topic, key=b"2", value=versions[version])
    assert producer.flush(10) == 0
    worker("consumer")
    reader = Consumer({"bootstrap.servers": BROKERS, "group.id": os.getenv("KAFKA_GROUP", "warehouse-dwh"),
                       "enable.auto.commit": False})
    try:
        for partition, (start, end) in offset_ranges().items():
            if end > start:
                pos = reader.committed([TopicPartition(topic, partition)], timeout=10)[0]
                assert pos.offset == end, (pos, end)
    finally:
        reader.close()


def check_document_changes(db):
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=8;
        UPDATE oltp.stock_line SET unit_price=10, modified_at=clock_timestamp(), change_id=8 WHERE line_id=3;
        INSERT INTO oltp.stock_line(document_id,line_no,product_id,qty,unit_price,change_id)
            VALUES (3,2,1,1,10.00,8);
        UPDATE oltp.stock_balance SET on_hand_qty=on_hand_qty+1,change_id=8,modified_at=clock_timestamp()
            WHERE product_id=1 AND warehouse_id=1;
        COMMIT;
    """)
    pipeline(db, 2)
    compare(db)
    for rev, line, header, ids in [(9, True, False, [3]), (10, False, True, [3, 5]), (11, True, True, [3, 5])]:
        with db.transaction():
            db.execute("UPDATE oltp.change_clock SET last_id=%s", (rev,))
            if line:
                db.execute("""UPDATE oltp.stock_line SET unit_price=unit_price+1, change_id=%s,
                              modified_at=clock_timestamp() WHERE line_id=3""", (rev,))
            if header:
                db.execute("""UPDATE oltp.stock_document SET document_no=%s, change_id=%s,
                              modified_at=clock_timestamp() WHERE document_id=3""", (f"R2-{rev}", rev))
        if rev == 11:
            worker("extractor", "extract", size=1)
            interrupted = last(db)
            assert db.execute("SELECT count(*) n FROM stg.movements WHERE batch_id=%s",
                              (interrupted["batch_id"],)).fetchone()["n"] == 1
        pipeline(db, len(ids))
        if rev == 11:
            assert all(last(db)[k] == interrupted[k] for k in ("batch_id","low_id","high_id","upper_bound"))
        result = db.execute("""
            SELECT source_id, version FROM stg.movements WHERE batch_id=%s ORDER BY source_id
        """, (last(db)["batch_id"],)).fetchall()
        assert [(r["source_id"], r["version"]) for r in result] == [(i, rev) for i in ids], result
        print("revision", rev, "line", line, "header", header, "ids", ids)
    compare(db)


def check_quality(db):
    check_constraints(db)
    check_envelope(db)
    offsets = {source: offset_ranges(source) for source in TOPICS}
    expected = invalid_sources(db)
    pipeline(db, len(expected), len(expected))
    check_rejections(db, last(db)["batch_id"], expected)
    pipeline(db, 0)
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=13;
        UPDATE oltp.stock_document SET modified_at=clock_timestamp(), change_id=13 WHERE document_no='REF';
        COMMIT;
    """)
    pipeline(db, 1, 1)
    ref = db.execute("""
        SELECT line_id FROM oltp.stock_document JOIN oltp.stock_line USING (document_id) WHERE document_no='REF'
    """).fetchone()["line_id"]
    check_rejections(db, last(db)["batch_id"], {
        f"movements:{ref}:13": {"UNKNOWN_WAREHOUSE", "UNKNOWN_SUPPLIER", "UNKNOWN_PRODUCT"}
    })
    assert offsets == {source: offset_ranges(source) for source in TOPICS}
    unique_keys(5)
    repair_references(db)
    pipeline(db, 4)
    assert not db.execute("""
        SELECT 1 FROM quarantine.rejected_rows WHERE resolved_at IS NULL
          AND (source_table <> 'movements' OR source_id=%s)
    """, (ref,)).fetchone()
    assert query(f"SELECT source_change_id FROM dwh.fact_movement WHERE movement_id={ref}") == "14"
    pipeline(db, 0)
    unique_keys(6)


def check_invalid_revisions(db):
    offsets = {source: offset_ranges(source) for source in TOPICS}
    db.execute("""
        BEGIN;
        UPDATE oltp.stock_line SET change_id=0 WHERE line_id=1;
        UPDATE oltp.stock_document SET change_id=-1 WHERE document_id=3;
        UPDATE oltp.supplier SET change_id=0, modified_at=clock_timestamp() WHERE supplier_id=1;
        UPDATE oltp.warehouse SET change_id=-2 WHERE warehouse_id=2;
        UPDATE oltp.product SET change_id=-1 WHERE product_id=2;
        UPDATE oltp.category SET change_id=0 WHERE category_id=2;
        UPDATE oltp.product_version SET change_id=0 WHERE product_version_id=1;
        UPDATE oltp.stock_balance SET change_id=0 WHERE warehouse_id=1;
        INSERT INTO oltp.category(category_code,name,change_id) VALUES ('C3','Без версий',0);
        INSERT INTO oltp.product(sku,change_id) VALUES ('P3',-1);
        INSERT INTO oltp.stock_document(document_no,kind,occurred_at,from_warehouse_id,change_id)
            VALUES ('EMPTY','SHIPMENT','2024-02-05',1,0);
        COMMIT;
    """)
    pipeline(db, 12, 12)
    batch = last(db)
    assert batch["low_id"] == batch["high_id"] == 14
    issues = db.execute("""
        SELECT source_table, source_id, error_code, error_message, payload FROM quarantine.rejected_rows
        WHERE batch_id=%s
    """, (batch["batch_id"],)).fetchall()
    assert not any(r["error_code"] == "DUPLICATE_ROW" for r in issues), issues
    issues = [r for r in issues if r["error_code"] == "INVALID_CHANGE_ID"]
    assert len(issues) == 12, issues
    fields = {(r["source_table"], r["source_id"]): r["error_message"] for r in issues}
    assert "change_id" in fields["movements", 1]
    assert all("document.change_id" in fields["movements", key] for key in (3, 5))
    assert "change_id" in fields["products", 1]
    assert all(f"{ref}.change_id" in fields["products", 2] for ref in ("product", "category"))
    assert ("warehouses", 2) in fields and ("suppliers", 1) in fields
    assert {r["payload"]["product_id"] for r in issues if r["source_table"] == "stock_balance"} == {1, 2}
    assert {"category", "product", "stock_document"} <= {r["source_table"] for r in issues}
    pipeline(db, 0)
    assert offsets == {source: offset_ranges(source) for source in TOPICS}
    check_no_delivery(db, batch["batch_id"])
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=15;
        UPDATE oltp.stock_line SET change_id=15, modified_at=clock_timestamp() WHERE line_id=1;
        UPDATE oltp.stock_document SET change_id=15, modified_at=clock_timestamp()
            WHERE document_id=3 OR document_no='EMPTY';
        UPDATE oltp.supplier SET change_id=15, modified_at=clock_timestamp() WHERE supplier_id=1;
        UPDATE oltp.warehouse SET change_id=15, modified_at=clock_timestamp() WHERE warehouse_id=2;
        UPDATE oltp.product SET change_id=15, modified_at=clock_timestamp() WHERE product_id=2 OR sku='P3';
        UPDATE oltp.category SET change_id=15, modified_at=clock_timestamp() WHERE category_id=2 OR category_code='C3';
        UPDATE oltp.product_version SET change_id=15, modified_at=clock_timestamp() WHERE product_version_id=1;
        UPDATE oltp.stock_balance SET change_id=15, modified_at=clock_timestamp() WHERE warehouse_id=1;
        COMMIT;
    """)
    pipeline(db, 7)
    assert not db.execute("SELECT 1 FROM quarantine.rejected_rows WHERE batch_id=%s AND resolved_at IS NULL",
                          (batch["batch_id"],)).fetchone()
    pipeline(db, 0)
    unique_keys(6)
    print("quality invalid change_id: 12 rejected, Kafka +0, DWH +0, 12 corrected, 7 published after correction")


def verify(db):
    check_schema(db)
    if last(db) or db.execute("SELECT 1 FROM oltp.product LIMIT 1").fetchone() or query(
            "SELECT count() FROM dwh.fact_movement") != "0" or any(
                start != end for source in TOPICS for start, end in offset_ranges(source).values()):
        raise RuntimeError("Для сценария нужна отдельная пустая среда")
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=1;
        INSERT INTO oltp.category(category_code,name,change_id) VALUES ('C','Категория',1);
        INSERT INTO oltp.warehouse(warehouse_code,name,change_id) VALUES ('A','А',1),('B','Б',1);
        INSERT INTO oltp.supplier(supplier_code,name,change_id) VALUES ('S','Поставщик',1);
        INSERT INTO oltp.product(sku,created_at,change_id) VALUES ('P','2023-01-01',1),('Q','2023-01-01',1);
        INSERT INTO oltp.product_version(product_id,category_id,name,valid_from,change_id)
            VALUES (1,1,'Товар','2023-01-01',1),(2,1,'Другой','2023-01-01',1);
        INSERT INTO oltp.stock_document(document_no,kind,occurred_at,to_warehouse_id,supplier_id,change_id)
            VALUES ('R1','RECEIPT','2024-01-30 21:00+00',1,1,1);
        INSERT INTO oltp.stock_line(document_id,line_no,product_id,qty,unit_price,change_id)
            VALUES (1,1,1,20,12.34,1);
        INSERT INTO oltp.stock_balance(warehouse_id,product_id,on_hand_qty,change_id) VALUES (1,1,20,1);
        COMMIT;
    """)
    worker("extractor", "extract")
    saved = last(db)
    assert saved["stage"] == "STARTED" and saved["mode"] == "initial"
    worker("extractor")
    assert last(db)["batch_id"] == saved["batch_id"] and last(db)["upper_bound"] == saved["upper_bound"]
    worker("publisher", "kafka")
    worker("publisher")
    assert last(db)["stage"] == "PUBLISHED" and last(db)["rows_loaded"] == 0
    worker("consumer", "clickhouse")
    worker("consumer")
    complete(db, 6)
    stages = db.execute("SELECT failed_stage FROM etl.run_log WHERE batch_id=%s ORDER BY run_id",
                        (saved["batch_id"],)).fetchall()
    assert [r["failed_stage"] for r in stages] == ["extractor", "publisher", "consumer", None], stages
    compare(db)
    pipeline(db, 0)
    compare(db)
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=2;
        UPDATE oltp.product_version SET valid_to='2024-02-01',change_id=2,modified_at=clock_timestamp()
            WHERE product_id=1;
        INSERT INTO oltp.product_version(product_id,category_id,name,valid_from,change_id)
            VALUES (1,1,'Новая версия','2024-02-01',2);
        INSERT INTO oltp.stock_document(document_no,kind,occurred_at,from_warehouse_id,to_warehouse_id,change_id)
            VALUES ('T1','TRANSFER','2024-02-01',1,2,2);
        INSERT INTO oltp.stock_document(document_no,kind,occurred_at,to_warehouse_id,supplier_id,change_id)
            VALUES ('R2','RECEIPT','2024-02-03',1,1,2);
        INSERT INTO oltp.stock_line(document_id,line_no,product_id,qty,unit_price,change_id)
            VALUES (2,1,1,5,NULL,2),(3,1,2,1,10.00,2);
        UPDATE oltp.stock_balance SET on_hand_qty=15,change_id=2,modified_at=clock_timestamp();
        INSERT INTO oltp.stock_balance(warehouse_id,product_id,on_hand_qty,change_id) VALUES (2,1,5,2),(1,2,1,2);
        COMMIT;
    """)
    pipeline(db, 4)
    compare(db)
    assert query("SELECT product_sk FROM dwh.fact_movement ORDER BY movement_id") == "1\n3\n2"
    balances = "SELECT closing_qty FROM mart.daily_stock WHERE day='2024-02-03' AND product_id=1 ORDER BY warehouse_sk"
    before = query(balances)
    assert before == "15\n5"
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=3;
        UPDATE oltp.stock_line SET qty=4,modified_at=clock_timestamp(),change_id=3 WHERE line_id=2;
        UPDATE oltp.stock_balance SET on_hand_qty=CASE warehouse_id WHEN 1 THEN 16 ELSE 4 END,
            modified_at=clock_timestamp(),change_id=3 WHERE product_id=1;
        COMMIT;
    """)
    worker("extractor")
    worker("publisher")
    worker("consumer", "receipts")
    worker("consumer", "facts")
    assert last(db)["stage"] == "LOADED"
    worker("consumer", "turnover")
    assert last(db)["stage"] == "LOADED" and query(balances) == before
    worker("consumer")
    complete(db, 1)
    replay_correction()
    compare(db)
    after = query(balances)
    assert after == "16\n4"
    print("correction movement=2 qty=5→4 closing", before.split(), "→", after.split())
    unique_keys(3)

    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=4;
        INSERT INTO oltp.stock_document(document_no,kind,occurred_at,from_warehouse_id,to_warehouse_id,change_id)
            VALUES ('T2','TRANSFER','2024-02-04',1,1,4);
        INSERT INTO oltp.stock_line(document_id,line_no,product_id,qty,change_id) VALUES (4,1,1,0,4);
        COMMIT;
    """)
    worker("extractor", "staging")
    offsets = offset_ranges()
    pipeline_rejected = last(db)["batch_id"]
    pipeline(db, 1, 1)
    assert last(db)["batch_id"] == pipeline_rejected
    assert offset_ranges() == offsets and query("SELECT count() FROM dwh.fact_movement WHERE movement_id=4") == "0"
    assert {r["error_code"] for r in db.execute("SELECT error_code FROM quarantine.rejected_rows")} == {"SAME_WAREHOUSE", "INVALID_QTY"}
    audit(db)  # Одно отклонённое движение с двумя причинами учитывается один раз.
    print("quarantine", db.execute("""
        SELECT payload::text AS raw FROM quarantine.rejected_rows WHERE error_code='SAME_WAREHOUSE'
    """).fetchone()["raw"], "INVALID_QTY SAME_WAREHOUSE, Kafka +0, DWH +0")
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=5;
        UPDATE oltp.stock_document SET to_warehouse_id=2,modified_at=clock_timestamp(),change_id=5 WHERE document_id=4;
        UPDATE oltp.stock_line SET qty=1,modified_at=clock_timestamp(),change_id=5 WHERE line_id=4;
        UPDATE oltp.stock_balance SET on_hand_qty=CASE warehouse_id WHEN 1 THEN 15 ELSE 5 END,
            modified_at=clock_timestamp(),change_id=5 WHERE product_id=1;
        COMMIT;
    """)
    pipeline(db, 1)
    audit(db)  # После исправления в сверке участвуют все четыре движения.
    assert db.execute("SELECT count(resolved_at) n FROM quarantine.rejected_rows WHERE batch_id=%s",
                      (pipeline_rejected,)).fetchone()["n"] == 2
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=6;
        UPDATE oltp.stock_line SET qty=1000,change_id=6,modified_at=clock_timestamp() WHERE line_id=4;
        COMMIT;
    """)
    pipeline(db, 1, 1)
    assert db.execute("""
        SELECT error_code FROM quarantine.rejected_rows WHERE batch_id=%s
    """, (last(db)["batch_id"],)).fetchone()["error_code"] == 'INSUFFICIENT_STOCK'
    assert query("SELECT qty FROM dwh.fact_movement WHERE movement_id=4") == "1"

    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=7;
        UPDATE oltp.stock_line SET qty=1,change_id=7,modified_at=clock_timestamp() WHERE line_id=4;
        UPDATE oltp.stock_line SET unit_price=-1,change_id=7,modified_at=clock_timestamp() WHERE line_id=3;
        UPDATE oltp.supplier SET name='Поставщик 2',change_id=7,modified_at=clock_timestamp() WHERE supplier_id=1;
        COMMIT;
    """)
    pipeline(db, 3, 1)
    assert query("SELECT source_change_id FROM dwh.fact_movement WHERE movement_id=3") == "2"
    assert query("SELECT count() FROM dwh.fact_movement_versions WHERE event_id='movements:3:7'") == "0"
    assert query("SELECT name FROM dwh.dim_supplier WHERE supplier_sk=1") == "Поставщик 2"
    check_document_changes(db)
    check_quality(db)
    check_invalid_revisions(db)
    print("OK: initial, empty, increment, correction, OLTP quarantine, reference recovery, Kafka replay, daily reconciliation")
