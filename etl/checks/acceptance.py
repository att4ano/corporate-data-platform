"""End-to-end acceptance run for a fresh, disposable Compose project only."""
import os
import subprocess
import sys
from pathlib import Path

import orjson
from confluent_kafka import Consumer, Producer, TopicPartition

from checks.reconciliation import compare, unique_keys
from pipeline.clickhouse.client import query
from pipeline.config import BROKERS, TOPICS


def worker(name, failure="", size=3):
    result = subprocess.run([sys.executable, Path(__file__).resolve().parents[1] / "run.py", name, "--once", "--size", str(size)],
                            env={**os.environ, "ETL_FAIL_AFTER": failure}, timeout=90,
                            stderr=subprocess.PIPE, text=True)
    if failure:
        assert result.returncode and f"ETL_FAIL_AFTER={failure}" in result.stderr, result.stderr
    elif result.returncode:
        raise RuntimeError(result.stderr)


def last(db):
    return db.execute("SELECT * FROM etl.batch_log ORDER BY started_at DESC LIMIT 1").fetchone()


def complete(db, read, rejected=0):
    b = last(db)
    assert b["status"] == "COMPLETED" and b["rows_read"] == read, b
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


def pipeline(db, read):
    for name in ("extractor", "publisher", "consumer"):
        worker(name)
    complete(db, read)


def end_offsets():
    client = Consumer({"bootstrap.servers": BROKERS, "group.id": "verification", "enable.auto.commit": False})
    try:
        topic = TOPICS["movements"]
        return [client.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
                for p in client.list_topics(topic, timeout=10).topics[topic].partitions]
    finally:
        client.close()


def replay_correction():
    """Redeliver the actual Kafka bytes: corrected version first, stale version last."""
    topic = TOPICS["movements"]
    reader = Consumer({"bootstrap.servers": BROKERS, "group.id": "verification", "enable.auto.commit": False})
    versions = {}
    try:
        for partition, end in enumerate(end_offsets()):
            reader.assign([TopicPartition(topic, partition, 0)])
            for _ in range(end):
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
        for partition, end in enumerate(end_offsets()):
            if end:
                pos = reader.committed([TopicPartition(topic, partition)], timeout=10)[0]
                assert pos.offset == end, (pos, end)
    finally:
        reader.close()


def check_document_changes(db):
    # Two positions on one old document. Change only prices / document metadata.
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=8;
        INSERT INTO oltp.stock_line(document_id,line_no,product_id,qty,unit_price,change_id)
            VALUES (3,2,1,1,10.00,8);
        UPDATE oltp.stock_balance SET on_hand_qty=on_hand_qty+1,change_id=8,modified_at=clock_timestamp()
            WHERE product_id=1 AND warehouse_id=1;
        COMMIT;
    """)
    pipeline(db, 1)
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


def verify(db):
    if last(db) or db.execute("SELECT 1 FROM oltp.product LIMIT 1").fetchone() or query(
            "SELECT count() FROM dwh.fact_movement") != "0" or any(end_offsets()):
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
    assert saved["status"] == "STARTED" and saved["mode"] == "initial"
    worker("extractor")
    assert last(db)["batch_id"] == saved["batch_id"] and last(db)["upper_bound"] == saved["upper_bound"]
    worker("publisher", "kafka")
    worker("publisher")
    assert last(db)["status"] == "PUBLISHED" and last(db)["rows_loaded"] == 0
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
    assert last(db)["status"] == "LOADED"
    worker("consumer")
    complete(db, 1)
    replay_correction()
    compare(db)
    after = query(balances)
    assert after == "16\n4"
    print("correction movement=2 qty=5→4 closing", before.split(), "→", after.split())
    unique_keys(3)

    # OLTP enforces the warehouse check. Inject the defect into the raw copy.
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=4;
        INSERT INTO oltp.stock_document(document_no,kind,occurred_at,from_warehouse_id,to_warehouse_id,change_id)
            VALUES ('T2','TRANSFER','2024-02-04',1,2,4);
        INSERT INTO oltp.stock_line(document_id,line_no,product_id,qty,change_id) VALUES (4,1,1,1,4);
        UPDATE oltp.stock_balance SET on_hand_qty=CASE warehouse_id WHEN 1 THEN 15 ELSE 5 END,
            modified_at=clock_timestamp(),change_id=4 WHERE product_id=1;
        COMMIT;
    """)
    worker("extractor", "staging")
    db.execute("""
        UPDATE stg.movements SET payload=jsonb_set(payload,'{document,to_warehouse_id}','1') || '{"qty":0}'
        WHERE status='PENDING'
    """)
    offsets = end_offsets()
    pipeline_rejected = last(db)["batch_id"]
    for name in ("extractor", "publisher", "consumer"):
        worker(name)
    complete(db, 1, 1)
    assert end_offsets() == offsets and query("SELECT count() FROM dwh.fact_movement WHERE movement_id=4") == "0"
    assert {r["error_code"] for r in db.execute("SELECT error_code FROM quarantine.rejected_rows")} == {"SAME_WAREHOUSE", "INVALID_QTY"}
    print("quarantine", db.execute("""
        SELECT payload::text AS raw FROM quarantine.rejected_rows WHERE error_code='SAME_WAREHOUSE'
    """).fetchone()["raw"], "INVALID_QTY SAME_WAREHOUSE, Kafka +0, DWH +0")
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=5;
        UPDATE oltp.stock_document SET modified_at=clock_timestamp(),change_id=5 WHERE document_id=4;
        COMMIT;
    """)
    pipeline(db, 1)
    compare(db)
    assert db.execute("SELECT count(resolved_at) n FROM quarantine.rejected_rows WHERE batch_id=%s",
                      (pipeline_rejected,)).fetchone()["n"] == 2
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=6;
        UPDATE oltp.stock_line SET qty=1000,change_id=6,modified_at=clock_timestamp() WHERE line_id=4;
        COMMIT;
    """)
    for name in ("extractor", "publisher", "consumer"):
        worker(name)
    complete(db, 1, 1)
    assert db.execute("""
        SELECT error_code FROM quarantine.rejected_rows WHERE batch_id=%s
    """, (last(db)["batch_id"],)).fetchone()["error_code"] == 'INSUFFICIENT_STOCK'
    assert query("SELECT qty FROM dwh.fact_movement WHERE movement_id=4") == "1"

    # Mix a correction and a supplier update with a duplicate and a broken header.
    db.execute("""
        BEGIN;
        UPDATE oltp.change_clock SET last_id=7;
        UPDATE oltp.stock_line SET qty=1,change_id=7,modified_at=clock_timestamp() WHERE line_id=4;
        UPDATE oltp.supplier SET name='Поставщик 2',change_id=7,modified_at=clock_timestamp() WHERE supplier_id=1;
        COMMIT;
    """)
    worker("extractor", "staging")
    db.execute("""
        INSERT INTO stg.events(batch_id,source_table,source_id,source_modified_at,version,payload)
        SELECT batch_id,source_table,source_id,source_modified_at,version,payload
        FROM stg.movements WHERE status='PENDING'
        UNION ALL
        SELECT batch_id,source_table,NULL,source_modified_at,version,jsonb_build_object('document','bad_header')
        FROM stg.movements WHERE status='PENDING'
    """)
    for name in ("extractor", "publisher", "consumer"):
        worker(name)
    complete(db, 4, 2)
    codes = db.execute("SELECT error_code FROM quarantine.rejected_rows WHERE batch_id=%s", (last(db)["batch_id"],))
    assert {"DUPLICATE_ROW", "INVALID_DOCUMENT", "MISSING_METADATA"} <= {r["error_code"] for r in codes}
    assert query("SELECT name FROM dwh.dim_supplier WHERE supplier_sk=1") == "Поставщик 2"
    compare(db)
    check_document_changes(db)
    print("OK: initial, empty, increment, correction, quarantine, stopped consumer, recovery, daily reconciliation")
