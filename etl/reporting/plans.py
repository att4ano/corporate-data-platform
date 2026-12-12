"""Re-run the old and current selection on the same completed incremental cuts."""
from pipeline.extractor.worker import CHANGED_MOVEMENTS
from .queries import snapshot

OLD = """
    SELECT source_id AS line_id FROM etl.source_movements
    WHERE source_id > %(after)s AND version <= %(high)s
      AND source_modified_at >= %(since)s::timestamptz AND source_modified_at < %(until)s
    ORDER BY source_id
"""


def explain(db):
    current = snapshot(db)
    batches = db.execute("""
        SELECT DISTINCT ON (high_id > low_id) batch_id, low_id AS low, high_id AS high,
               lower_bounds->>'movements' AS since, upper_bound AS until, 0 AS after
        FROM etl.batch_log WHERE status='COMPLETED' AND mode='incremental'
        ORDER BY high_id > low_id, started_at DESC
    """).fetchall()
    if not batches:
        raise RuntimeError("Нужна хотя бы одна завершённая инкрементальная партия")
    db.execute("ANALYZE oltp.stock_document, oltp.stock_line")
    for params in batches:
        print(f"Партия {params['batch_id']} ({params['low']}, {params['high']}] "
              f"[{params['since']}, {params['until']})")
        for label, statement in (("modified_at", OLD), ("change_id", CHANGED_MOVEMENTS)):
            print(f"\n{label} — EXPLAIN (ANALYZE, BUFFERS)")
            for row in db.execute("EXPLAIN (ANALYZE, BUFFERS) " + statement, params):
                print(row["QUERY PLAN"].rstrip())
        old = db.execute(OLD, params).fetchall()
        new = db.execute(CHANGED_MOVEMENTS, params).fetchall()
        if old != new:
            raise RuntimeError(f"Разные наборы ключей для {params['batch_id']}")
        print(f"\nНаборы ключей совпали, движений {len(new)}.\n")
    if snapshot(db) != current:
        raise RuntimeError("Данные изменились во время проверки")
