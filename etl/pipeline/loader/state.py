"""Durable delivery receipts and atomic completion of a PostgreSQL batch."""
from .. import attempts


def delivered_ids(db, batch_id, ids):
    rows = db.execute("""
        SELECT event_id FROM etl.delivery_receipts WHERE batch_id=%s AND event_id=ANY(%s)
    """, (batch_id, ids))
    return {row["event_id"] for row in rows}


def record_delivery(db, batch_id, source, ids):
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
        if changed != len(ids):
            raise RuntimeError(f"В staging нет ожидаемых событий партии {batch_id}")
        db.execute("UPDATE etl.batch SET rows_loaded=rows_loaded+%s WHERE batch_id=%s",
                   (changed, batch_id))


def check_receipts(db, batch_id):
    missing = db.execute("""
        SELECT event_id FROM stg.events WHERE batch_id=%s AND status='PUBLISHED'
        EXCEPT SELECT event_id FROM etl.delivery_receipts WHERE batch_id=%s LIMIT 1
    """, (batch_id, batch_id)).fetchone()
    if missing:
        raise RuntimeError(f"Нет подтверждения события {missing['event_id']}")


def receipt_counts(db, batch_id):
    rows = db.execute("""
        SELECT source_table, count(*) n FROM etl.delivery_receipts WHERE batch_id=%s GROUP BY source_table
    """, (batch_id,))
    return {row["source_table"]: row["n"] for row in rows}


def save_stock(db, batch_id):
    db.execute("""
        INSERT INTO etl.movement_state (movement_id, occurred_at, product_id, from_id, to_id, qty)
        SELECT movement_id, occurred_at, product_id, from_id, to_id, qty
        FROM etl.staged_movements WHERE batch_id=%s AND status='PUBLISHED'
        ON CONFLICT (movement_id) DO UPDATE SET
            occurred_at=excluded.occurred_at, product_id=excluded.product_id,
            from_id=excluded.from_id, to_id=excluded.to_id, qty=excluded.qty
    """, (batch_id,))


def complete(db, batch):
    batch_id = batch["batch_id"]
    with db.transaction():
        attempts.finish(db, batch_id)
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
