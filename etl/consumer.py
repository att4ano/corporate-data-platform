"""Write ClickHouse first, persist delivery receipts, then commit Kafka offsets."""
import os
from collections import defaultdict
from uuid import UUID

import orjson
from confluent_kafka import Consumer, KafkaException, TopicPartition

import warehouse
from common import BROKERS, TOPICS, active, advance, fault
from inventory import save_stock


def deliver(db, messages):
    groups = defaultdict(dict)
    offsets = {}
    for message in messages:
        if message.error():
            raise KafkaException(message.error())
        event = orjson.loads(message.value())
        source, key = event["source_table"], event["source_id"]
        identity = f"{source}:{key}:{event['version']}"
        if (TOPICS[source] != message.topic() or message.key() != str(key).encode()
                or event["event_id"] != identity):
            raise ValueError(f"Некорректный ключ или топик {identity}")
        groups[UUID(event["batch_id"]), source][identity] = event
        offsets[message.topic(), message.partition()] = message.offset() + 1

    for (batch_id, source), events in groups.items():
        ids = list(events)
        received = db.execute("""
            SELECT event_id FROM etl.delivery_receipts WHERE batch_id=%s AND event_id=ANY(%s)
        """, (batch_id, ids))
        for row in received:
            del events[row["event_id"]]
        if not events:
            continue
        ids = list(events)
        warehouse.append(source, events.values())
        fault("clickhouse")
        with db.transaction():
            # The consumer can overtake the publisher's PostgreSQL commit.
            changed = db.execute("""
                INSERT INTO etl.delivery_receipts
                    (batch_id, event_id, source_table, source_id, version, reference_data)
                SELECT batch_id, event_id, source_table, source_id, version,
                       CASE WHEN source_table <> 'movements' THEN payload END
                FROM stg.events WHERE batch_id=%s AND source_table=%s AND event_id=ANY(%s)
                  AND status IN ('READY','PUBLISHED')
                ON CONFLICT DO NOTHING
            """, (batch_id, source, ids)).rowcount
            if changed != len(events):
                raise RuntimeError(f"В staging нет ожидаемых событий партии {batch_id}")
            db.execute("UPDATE etl.batch SET rows_loaded=rows_loaded+%s WHERE batch_id=%s",
                       (changed, batch_id))
        fault("receipts")
    # No partition advances if any insert/receipt in this poll failed. Redelivery
    # of the preceding successful groups is harmless, including after a rebalance.
    return [TopicPartition(topic, part, offset) for (topic, part), offset in offsets.items()]


def reconcile(db):
    batch = active(db)
    if not batch:
        return True
    batch_id = batch["batch_id"]
    if batch["status"] == "PUBLISHED":
        if batch["rows_loaded"] != batch["expected_events"]:
            return False
        missing = db.execute("""
            SELECT event_id FROM stg.events WHERE batch_id=%s AND status='PUBLISHED'
            EXCEPT SELECT event_id FROM etl.delivery_receipts WHERE batch_id=%s LIMIT 1
        """, (batch_id, batch_id)).fetchone()
        if missing:
            raise RuntimeError(f"Нет подтверждения события {missing['event_id']}")
        advance(db, batch_id, "PUBLISHED", "LOADED")
    elif batch["status"] != "LOADED":
        return False

    if batch["expected_events"]:
        counts = db.execute("""
            SELECT source_table, count(*) n FROM etl.delivery_receipts WHERE batch_id=%s GROUP BY source_table
        """, (batch_id,))
        warehouse.rebuild(batch_id, {r["source_table"]: r["n"] for r in counts})
    with db.transaction():
        save_stock(db, batch_id)
        db.execute("""
            UPDATE etl.watermarks SET modified_before=%s, change_id=%s, batch_id=%s
        """, (batch["upper_bound"], batch["high_id"], batch_id))
        db.execute("""
            UPDATE etl.checkpoint SET last_success_id=%s, last_batch_id=%s WHERE pipeline_name='warehouse'
        """, (batch["high_id"], batch_id))
        db.execute("""
            UPDATE etl.batch SET stage='COMPLETED', status='success', finished_at=clock_timestamp(),
                                 failed_stage=NULL, error_message=NULL WHERE batch_id=%s
        """, (batch_id,))
    print(batch_id, "COMPLETED", f"loaded={batch['rows_loaded']} rejected={batch['rows_rejected']}", flush=True)
    return True


def run(db, size, once):
    client = Consumer({"bootstrap.servers": BROKERS, "group.id": os.getenv("KAFKA_GROUP", "warehouse-dwh"),
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "auto.offset.reset": "earliest", "max.poll.interval.ms": 900000})
    client.subscribe(list(TOPICS.values()))
    try:
        while True:
            messages = client.consume(num_messages=size, timeout=1.0)
            if messages:
                offsets = deliver(db, messages)
                committed = client.commit(offsets=offsets, asynchronous=False)
                for part in committed:
                    if part.error:
                        raise KafkaException(part.error)
            if reconcile(db) and once:
                return
    finally:
        client.close()
