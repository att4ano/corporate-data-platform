from decimal import Decimal

from checks.reconciliation import AUDIT_LINES, compare, unique_keys
from pipeline.clickhouse.client import query
from .queries import snapshot


def pairs(sql):
    result = {}
    for line in query(sql).splitlines():
        w, p, *values = line.split("\t")
        result[int(w), int(p)] = tuple(Decimal(v) for v in values)
    return result


def audit(db):
    batch = snapshot(db)
    print(f"batch={batch['batch_id']} revision={batch['high_id']} read={batch['rows_read']} "
          f"loaded={batch['rows_loaded']} rejected={batch['rows_rejected']}")
    for source in db.execute("""
        SELECT source_table, count(*) n FROM etl.delivery_receipts
        WHERE batch_id=%s GROUP BY source_table ORDER BY source_table
    """, (batch["batch_id"],)):
        print(f"{source['source_table']} +{source['n']}")
    counts = db.execute(f"""
        SELECT (SELECT count(*) FROM oltp.stock_line) AS total, count(*) AS accepted
        FROM ({AUDIT_LINES}) AS lines
    """).fetchone()
    total, accepted = counts["total"], counts["accepted"]
    print(f"oltp.stock_line rows={total} quarantined={total - accepted} accepted={accepted}")
    unique_keys(accepted)
    source = db.execute(f"""
        SELECT wh, product_id, sum(delta) AS stock,
               sum(CASE WHEN kind='RECEIPT' THEN qty * unit_price ELSE 0 END) AS receipts,
               sum(CASE WHEN kind='SHIPMENT' THEN qty * unit_price ELSE 0 END) AS shipments
        FROM oltp.stock_document JOIN ({AUDIT_LINES}) AS lines USING (document_id)
        CROSS JOIN LATERAL (VALUES (from_warehouse_id, -qty), (to_warehouse_id, qty)) s(wh, delta)
        WHERE wh IS NOT NULL GROUP BY 1,2
    """)
    expected = {(r["wh"], r["product_id"]): (r["stock"], r["receipts"], r["shipments"]) for r in source}
    balances = {(r["warehouse_id"], r["product_id"]): r["on_hand_qty"]
                for r in db.execute("SELECT * FROM oltp.stock_balance")}
    facts = pairs("""
        SELECT wh, product_id, sum(if(wh=to_warehouse_sk, toInt64(qty), -toInt64(qty))),
               sumIf(ifNull(amount,0), kind='RECEIPT'), sumIf(ifNull(amount,0), kind='SHIPMENT')
        FROM dwh.fact_movement ARRAY JOIN [from_warehouse_sk,to_warehouse_sk] AS wh
        WHERE wh != 0 GROUP BY wh, product_id
    """)
    marts = pairs("""
        SELECT warehouse_sk, product_id, argMax(closing_qty,day), sum(receipt_amount), sum(shipment_amount)
        FROM mart.daily_stock LEFT JOIN mart.daily_turnover USING (day,warehouse_sk,product_id)
        GROUP BY warehouse_sk, product_id
    """)
    for key in expected.keys() | balances.keys() | facts.keys() | marts.keys():
        if not (key in expected and expected[key] == facts.get(key) == marts.get(key)
                and balances.get(key) == expected[key][0]):
            raise ValueError((key, expected.get(key), balances.get(key), facts.get(key), marts.get(key)))
    stock, receipts, shipments = map(sum, zip(*expected.values()))
    print(f"pairs={len(expected)} stock={stock} receipt_rub={receipts} "
          f"shipment_rub={shipments} turnover_rub={receipts+shipments}")
    days = compare(db)
    if snapshot(db) != batch:
        raise RuntimeError("Источник изменился во время проверки")
    print(f"OK: matched daily rows={days}, all warehouse and product totals agree")


def trace(db, movement):
    batch = snapshot(db)
    row = db.execute("""
        SELECT e.batch_id, e.event_id, e.status, e.payload::text AS raw, r.received_at
        FROM stg.movements e JOIN etl.delivery_receipts r USING (batch_id,event_id)
        WHERE e.source_id=%s ORDER BY e.version DESC LIMIT 1
    """, (movement,)).fetchone()
    if not row:
        raise ValueError("Нет подтверждённого события в staging, проверьте ID и срок хранения")
    print("stg.movements", row["status"], row["raw"])
    print("etl.delivery_receipts", row["batch_id"], row["event_id"], row["received_at"])
    result = query("""
        SELECT f.event_id, f.kind, f.qty, f.day, f.product_id, f.wh AS warehouse,
               t.receipt_qty, t.shipment_qty, t.transfer_in_qty, t.transfer_out_qty,
               s.opening_qty, s.closing_qty
        FROM (
            SELECT *, arrayJoin([from_warehouse_sk,to_warehouse_sk]) AS wh
            FROM dwh.fact_movement
            WHERE event_id={event:String} AND batch_id={batch:UUID} AND movement_id={id:UInt64}
        ) f
        INNER JOIN mart.daily_turnover t ON (f.day,f.wh,f.product_id)=(t.day,t.warehouse_sk,t.product_id)
        INNER JOIN mart.daily_stock s ON (f.day,f.wh,f.product_id)=(s.day,s.warehouse_sk,s.product_id)
        ORDER BY warehouse FORMAT TSVWithNames
    """, parameters={"event": row["event_id"], "batch": row["batch_id"], "id": movement})
    if "\n" not in result or snapshot(db) != batch:
        raise ValueError("Событие отсутствует в факте или витринах либо партия изменилась")
    print("dwh.fact_movement → mart.daily_turnover → mart.daily_stock")
    print(result)
