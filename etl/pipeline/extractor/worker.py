from .. import attempts
from ..config import SOURCES, fault
from ..postgres import active, advance
from .inventory import check_stock
from .queries import CHANGED_MOVEMENTS, INVALID_REVISIONS, SOURCE_SQL
from .validation import REVISION_ONLY, Catalog


def start(db):
    with db.transaction():
        high = db.execute("SELECT last_id FROM oltp.change_clock WHERE singleton FOR UPDATE").fetchone()
        batch_id = db.execute("""
            INSERT INTO etl.batch (mode, low_id, high_id, stage, lower_bounds, upper_bound)
            SELECT CASE WHEN count(batch_id) = 0 THEN 'initial' ELSE 'incremental' END,
                   min(change_id), %s, 'STARTED',
                   jsonb_object_agg(source_table, modified_before), clock_timestamp()
            FROM etl.watermarks RETURNING batch_id
        """, (high["last_id"],)).fetchone()["batch_id"]
        attempts.begin(db, batch_id)
        return batch_id


def extract_movements(db, batch_id, bounds, last, size):
    params = {"low": bounds["low_id"], "high": bounds["high_id"], "after": last}
    with db.cursor(name="changed_movements", withhold=True) as keys:
        with db.transaction():
            keys.execute(CHANGED_MOVEMENTS, params)
        while chunk := keys.fetchmany(size):
            db.execute(f"""
                INSERT INTO stg.events (batch_id, source_table, source_id, source_modified_at, version, payload)
                SELECT %s, 'movements', source_id, source_modified_at, version, payload
                FROM ({SOURCE_SQL["movements"]}) AS s
                WHERE source_id=ANY(%s::bigint[]) AND version <= %s ORDER BY source_id
            """, (batch_id, [row["line_id"] for row in chunk], bounds["high_id"]))
            fault("extract")


def extract(db, batch_id, source, size):
    query = f"""
        WITH slice AS (
            SELECT s.* FROM ({SOURCE_SQL[source]}) s JOIN etl.batch b ON b.batch_id = %(batch)s
            WHERE s.source_id > %(after)s AND s.version <= b.high_id
              AND s.source_modified_at >= (b.lower_bounds ->> %(source)s)::timestamptz
              AND s.source_modified_at < b.upper_bound
            ORDER BY s.source_id LIMIT %(size)s
        ), copied AS (
            INSERT INTO stg.events (batch_id, source_table, source_id, source_modified_at, version, payload)
            SELECT %(batch)s, %(source)s, source_id, source_modified_at, version, payload
            FROM slice ORDER BY source_id RETURNING source_id
        ) SELECT max(source_id) AS last_id, count(*) AS n FROM copied
    """
    params = dict(batch=batch_id, source=source, size=size)
    last = db.execute("""
        SELECT coalesce(max(source_id), 0) AS id FROM stg.events
        WHERE batch_id = %(batch)s AND source_table = %(source)s
    """, params).fetchone()["id"]
    if source == "movements":
        bounds = db.execute("SELECT mode, low_id, high_id FROM etl.batch WHERE batch_id=%s",
                            (batch_id,)).fetchone()
        if bounds["mode"] == "incremental":
            extract_movements(db, batch_id, bounds, last, size)
            return
    while True:
        chunk = db.execute(query, {**params, "after": last}).fetchone()
        if chunk["n"]:
            fault("extract")
        if chunk["n"] < size:
            return
        last = chunk["last_id"]


def validate(db, batch_id, size):
    db.execute(INVALID_REVISIONS, {"batch": batch_id, "standalone": list(REVISION_ONLY)})
    catalog = Catalog(db, batch_id)
    for source in SOURCES + REVISION_ONLY:
        with db.cursor(name="pending") as cursor:
            cursor.execute("""
                SELECT *, row_number() OVER (
                    PARTITION BY source_id, version,
                        CASE WHEN source_table='stock_balance' THEN payload->'product_id' END
                    ORDER BY stg_id
                ) > 1 AS duplicate
                FROM stg.events WHERE batch_id = %s AND source_table = %s AND status = 'PENDING'
                ORDER BY stg_id
            """, (batch_id, source))
            while chunk := cursor.fetchmany(size):
                good, rejected = [], []
                for row in chunk:
                    errors, product_sk = catalog.validate(row)
                    if errors:
                        rejected.extend((code, message, source, row["stg_id"]) for code, message in errors.items())
                    else:
                        good.append((row["stg_id"], product_sk))
                if good:
                    ids, keys = zip(*good)
                    db.execute("""
                        UPDATE stg.events e SET status = 'READY', product_sk = v.sk
                        FROM unnest(%s::bigint[], %s::bigint[]) AS v(id, sk)
                        WHERE e.source_table = %s AND e.stg_id = v.id
                    """, (list(ids), list(keys), source))
                if rejected:
                    with db.cursor() as writer:
                        writer.executemany("""
                            INSERT INTO quarantine.rejected_rows
                                (batch_id, source_table, stg_id, source_id, payload, error_code, error_message)
                            SELECT batch_id, source_table, stg_id, source_id, payload, %s, %s
                            FROM stg.events WHERE source_table = %s AND stg_id = %s
                            ON CONFLICT DO NOTHING
                        """, rejected)
                    db.execute("""
                        UPDATE stg.events SET status = 'REJECTED' WHERE source_table = %s AND stg_id = ANY(%s)
                    """, (source, [r[-1] for r in rejected]))
    check_stock(db, batch_id)
    db.execute("""
        UPDATE quarantine.rejected_rows q SET resolved_at = clock_timestamp()
        FROM stg.events e WHERE q.resolved_at IS NULL AND q.batch_id <> e.batch_id
          AND q.source_table = e.source_table AND q.source_id = e.source_id
          AND e.batch_id = %s AND e.status = 'READY'
    """, (batch_id,))
    db.execute("""
        UPDATE etl.batch SET rows_read = s.n, rows_rejected = s.rejected
        FROM (SELECT count(*) n, count(*) FILTER (WHERE status='REJECTED') rejected
              FROM stg.events WHERE batch_id = %s) s WHERE batch_id = %s
    """, (batch_id, batch_id))


def run(db, size):
    batch = active(db)
    if batch and batch["status"] != "STARTED":
        print(batch["batch_id"], batch["status"], "Дождитесь завершения активной партии.")
        return
    batch_id = batch["batch_id"] if batch else start(db)
    print(batch_id, "STARTED", flush=True)
    for source in SOURCES:
        extract(db, batch_id, source, size)
    fault("staging")
    with db.transaction():
        validate(db, batch_id, size)
        db.execute("ANALYZE stg.events")
        advance(db, batch_id, "STARTED", "VALIDATED")
