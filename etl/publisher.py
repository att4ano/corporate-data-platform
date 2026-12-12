"""Publish only validated records. A broker acknowledgement belongs to one stg_id."""
import time
from datetime import datetime, timezone

import orjson
from confluent_kafka import Producer

from common import BROKERS, MOSCOW, TOPICS, active, advance, fault


def utc(value):
    return datetime.fromisoformat(value).astimezone(timezone.utc).isoformat(timespec="microseconds")


def transform(row):
    source, key, p = row["source_table"], row["source_id"], row["payload"]
    if source == "products":
        return dict(product_sk=key, product_id=p["product_id"], sku=p["product"]["sku"].strip(),
                    product_name=p["name"].strip(), category_code=p["category"]["category_code"].strip(),
                    category_name=p["category"]["name"].strip(), valid_from=utc(p["valid_from"]),
                    valid_to=utc(p["valid_to"]) if p.get("valid_to") else None)
    if source != "movements":
        entity = source.removesuffix("s")
        code = entity + "_code"
        return {entity + "_sk": key, code: p[code].strip(), "name": p["name"].strip()}

    doc = p["document"]
    price, qty = p.get("unit_price"), p["qty"]
    occurred = datetime.fromisoformat(doc["occurred_at"])
    return dict(movement_id=key, document_id=doc["document_id"], document_no=doc["document_no"].strip(),
                line_no=p["line_no"], occurred_at=utc(doc["occurred_at"]),
                day=occurred.astimezone(MOSCOW).date(), kind=doc["kind"],
                product_sk=row["product_sk"], product_id=p["product_id"],
                from_warehouse_sk=doc.get("from_warehouse_id") or 0, to_warehouse_sk=doc.get("to_warehouse_id") or 0,
                supplier_sk=doc.get("supplier_id") or 0, qty=qty,
                unit_price=None if price is None else format(price, ".2f"),
                amount=None if price is None else format(price * qty, ".2f"))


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
            event = {k: row[k] for k in ("event_id", "batch_id", "source_table", "source_id", "version")}
            event["operation"] = "UPDATE" if row["previously_delivered"] else "INSERT"
            event["payload"] = transform(row)
            producer.produce(TOPICS[row["source_table"]], key=str(row["source_id"]), value=orjson.dumps(event),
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
