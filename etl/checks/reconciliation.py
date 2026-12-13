from decimal import Decimal

from pipeline.clickhouse.client import query


# Несколько причин отказа могут относиться к одной строке. Исправленные строки
# снова участвуют в сверке, а отклонённый дубль не отменяет принятую запись.
AUDIT_LINES = """
    SELECT l.* FROM oltp.stock_line l
    WHERE NOT EXISTS (
        SELECT FROM quarantine.rejected_rows q
        WHERE q.source_table = 'movements' AND q.source_id = l.line_id
          AND q.resolved_at IS NULL AND q.error_code <> 'DUPLICATE_ROW'
    )
"""


def unique(table, key):
    counts = query(f"SELECT count(), uniqExact({key}) FROM {table}")
    total, distinct = map(int, counts.split("\t"))
    if total != distinct:
        raise ValueError(f"{table} содержит дубли {counts}")
    print(f"{table} rows={total} unique={distinct}")
    return total


def unique_keys(n):
    if not n or unique("dwh.fact_movement", "movement_id") != n:
        raise ValueError("Разное число движений или источник пуст")
    unique("mart.daily_turnover", "(day,warehouse_sk,product_id)")
    unique("mart.daily_stock", "(day,warehouse_sk,product_id)")


def compare(db):
    expected = db.execute(f"""
        WITH daily AS (
            SELECT (occurred_at AT TIME ZONE 'Europe/Moscow')::date AS day, wh, product_id,
                   sum(delta) net, sum(CASE WHEN unit_price IS NULL THEN 0 ELSE qty * unit_price END) money
            FROM oltp.stock_document JOIN ({AUDIT_LINES}) AS lines USING (document_id)
            CROSS JOIN LATERAL (VALUES (from_warehouse_id, -qty), (to_warehouse_id, qty)) s(wh, delta)
            WHERE wh IS NOT NULL GROUP BY 1,2,3
        ), days AS (
            SELECT wh, product_id, generate_series(min(day), (SELECT max(day) FROM daily),'1 day')::date AS day
            FROM daily GROUP BY 1,2
        )
        SELECT day, wh, product_id, coalesce(money, 0) turnover,
               sum(coalesce(net,0)) OVER (PARTITION BY wh, product_id ORDER BY day) closing
        FROM days LEFT JOIN daily USING (day,wh,product_id) ORDER BY 1,2,3
    """).fetchall()
    got = query("""
        SELECT s.day, s.warehouse_sk, s.product_id, t.turnover_amount, s.closing_qty
        FROM mart.daily_stock s LEFT JOIN mart.daily_turnover t USING(day,warehouse_sk,product_id)
        ORDER BY 1,2,3
    """)
    actual = [(day, int(w), int(p), Decimal(money), int(qty))
              for day, w, p, money, qty in (line.split("\t") for line in got.splitlines())]
    if len(expected) != len(actual):
        raise ValueError((len(expected), len(actual)))
    for row, received in zip(expected, actual):
        if (str(row["day"]), row["wh"], row["product_id"], row["turnover"], row["closing"]) != received:
            raise ValueError((row, received))
    return len(actual)
