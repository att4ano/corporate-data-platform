"""Publish only validated records. A broker acknowledgement belongs to one stg_id."""
import time

import orjson
from confluent_kafka import Producer

from ..config import BROKERS, TOPICS, fault
from ..postgres import active, advance
from .events import make_event


def publish(db, producer, batch, size):
    batch_id = batch["batch_id"]
    rows = db.execute("""
        SELECT s.*, EXISTS (SELECT FROM etl.delivery_receipts r
                            WHERE r.source_table=s.source_table AND r.source_id=s.source_id
                              AND r.batch_id <> s.batch_id) AS previously_delivered
        FROM stg.events s WHERE s.batch_id=%s AND s.status='READY'
        ORDER BY s.stg_id LIMIT %s
    """, (batch_id, size)).fetchall()
    if not rows:
        if batch["rows_published"] != batch["expected_events"]:
            raise RuntimeError("Число подтверждений Kafka расходится с ожидаемым")
        advance(db, batch_id, "VALIDATED", "PUBLISHED")
        return

    confirmed, failures = [], []

    def delivered(err, message, stg_id):
        if err is None:
            confirmed.append(stg_id)
        else:
            failures.append(str(err))

    try:
        for row in rows:
            producer.produce(TOPICS[row["source_table"]], key=str(row["source_id"]), value=orjson.dumps(make_event(row)),
                             on_delivery=lambda err, msg, i=row["stg_id"]: delivered(err, msg, i))
    finally:
        remaining = producer.flush(35)
        if confirmed:
            fault("kafka")
            with db.transaction():
                changed = db.execute("""
                    UPDATE stg.events SET status='PUBLISHED'
                    WHERE batch_id=%s AND status='READY' AND stg_id=ANY(%s)
                """, (batch_id, confirmed)).rowcount
                db.execute("UPDATE etl.batch SET rows_published=rows_published+%s WHERE batch_id=%s",
                           (changed, batch_id))
    if failures or remaining:
        raise RuntimeError(f"Kafka: {len(failures)} ошибок, {remaining} без ответа. {failures[:1]}")


def run(db, size, once):
    producer = Producer({"bootstrap.servers": BROKERS, "enable.idempotence": True, "acks": "all",
                         "message.timeout.ms": 30000, "compression.type": "lz4"})
    while True:
        batch = active(db)
        if batch and batch["status"] == "VALIDATED":
            publish(db, producer, batch, size)
        elif once:
            return
        else:
            time.sleep(1)
