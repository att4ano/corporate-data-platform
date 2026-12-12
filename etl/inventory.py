"""Replay signed movements in business time, replacing old versions by key."""
from collections import Counter

from psycopg.rows import tuple_row


def check_stock(db, batch_id):
    if not db.execute("SELECT 1 FROM etl.staged_movements WHERE batch_id=%s LIMIT 1", (batch_id,)).fetchone():
        return
    while True:
        stock = Counter()
        invalid = set()
        corrections = {}
        # Replacing an old receipt can invalidate an already accepted expense.
        # Keep the accepted history and quarantine the conflicting correction.
        for r in db.execute("""
            SELECT c.stg_id, p.product_id AS old_product, c.product_id
            FROM etl.staged_movements c JOIN etl.movement_state p USING (movement_id)
            WHERE c.batch_id=%s
        """, (batch_id,)):
            for product in (r["old_product"], r["product_id"]):
                corrections.setdefault(product, set()).add(r["stg_id"])
        with db.cursor(name="ledger", row_factory=tuple_row) as cursor:
            cursor.execute("""
                WITH changes AS (
                    SELECT stg_id, movement_id, occurred_at, product_id, from_id, to_id, qty
                    FROM etl.staged_movements WHERE batch_id=%s
                )
                SELECT * FROM changes
                UNION ALL
                SELECT NULL, p.* FROM etl.movement_state p
                WHERE NOT EXISTS (SELECT FROM changes c WHERE c.movement_id=p.movement_id)
                ORDER BY occurred_at, movement_id
            """, (batch_id,))
            for stg_id, _, _, product, source, target, qty in cursor:
                if source and stock[source, product] < qty:
                    if stg_id is not None:
                        invalid.add(stg_id)
                        if stg_id in corrections.get(product, ()):
                            break  # Restore its previous version before continuing.
                    elif product in corrections:
                        invalid.update(corrections[product])
                        break
                    else:
                        raise RuntimeError("Нарушена история проведённых движений")
                    continue
                if source:
                    stock[source, product] -= qty
                if target:
                    stock[target, product] += qty
        if not invalid:
            return
        db.execute("""
            WITH rejected AS (
                UPDATE stg.movements SET status='REJECTED'
                WHERE batch_id=%s AND stg_id=ANY(%s)
                RETURNING batch_id, source_table, stg_id, source_id, payload
            )
            INSERT INTO quarantine.rejected_rows
                (batch_id, source_table, stg_id, source_id, payload, error_code, error_message)
            SELECT *, 'INSUFFICIENT_STOCK', 'Операция приводит к отрицательному остатку'
            FROM rejected ON CONFLICT DO NOTHING
        """, (batch_id, list(invalid)))


def save_stock(db, batch_id):
    db.execute("""
        INSERT INTO etl.movement_state (movement_id, occurred_at, product_id, from_id, to_id, qty)
        SELECT movement_id, occurred_at, product_id, from_id, to_id, qty
        FROM etl.staged_movements WHERE batch_id=%s AND status='PUBLISHED'
        ON CONFLICT (movement_id) DO UPDATE SET
            occurred_at=excluded.occurred_at, product_id=excluded.product_id,
            from_id=excluded.from_id, to_id=excluded.to_id, qty=excluded.qty
    """, (batch_id,))
