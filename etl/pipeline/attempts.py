"""A run spans workers and ends at a reported failure or the batch commit."""

STAGES = {"extractor": ["STARTED"], "publisher": ["VALIDATED"],
          "consumer": ["VALIDATED", "PUBLISHED", "LOADED"]}


def begin(db, batch_id):
    # Concurrent workers share one running attempt, including in live mode.
    db.execute("""
        INSERT INTO etl.run_log (batch_id, rows_read, rows_rejected, rows_published, rows_loaded)
        SELECT batch_id, rows_read, rows_rejected, rows_published, rows_loaded
        FROM etl.batch b WHERE batch_id=%s AND stage <> 'COMPLETED'
          AND NOT EXISTS (SELECT FROM etl.run_log r WHERE r.batch_id=b.batch_id AND r.status='running')
        ON CONFLICT (batch_id) WHERE status='running' DO NOTHING
    """, (batch_id,))


def finish(db, batch_id, worker=None, error=None):
    # Take cumulative counters from the durable batch, never add retries.
    # A failed extraction may have committed staging rows before validation.
    result = db.execute("""
        UPDATE etl.run_log r
        SET finished_at=clock_timestamp(), status=%s, failed_stage=%s, error_message=%s,
            rows_read=CASE WHEN b.stage='STARTED' THEN
                (SELECT count(*) FROM stg.events e WHERE e.batch_id=b.batch_id)
                ELSE b.rows_read END,
            rows_rejected=b.rows_rejected, rows_published=b.rows_published, rows_loaded=b.rows_loaded
        FROM etl.batch b WHERE r.batch_id=b.batch_id AND b.batch_id=%s AND r.status='running'
    """, ("failed" if worker else "success", worker, error, batch_id))
    if result.rowcount != 1:
        raise RuntimeError(f"У партии {batch_id} нет открытой попытки")


def fail(db, worker, exc):
    error = (str(exc) or type(exc).__name__)[:2000]
    with db.transaction():
        batch = db.execute("""
            UPDATE etl.batch SET failed_stage=%s, error_message=%s
            WHERE upper_bound IS NOT NULL AND stage=ANY(%s)
            RETURNING batch_id
        """, (worker, error, STAGES[worker])).fetchone()
        if batch:
            begin(db, batch["batch_id"])
            finish(db, batch["batch_id"], worker, error)
