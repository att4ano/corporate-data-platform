"""Append typed events, then rebuild consistent reporting tables for a closed batch."""
import os
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import orjson

from common import fault


TABLES = {
    "products": ("dim_product", "product_sk"),
    "suppliers": ("dim_supplier", "supplier_sk"),
    "warehouses": ("dim_warehouse", "warehouse_sk"),
    "movements": ("fact_movement", "movement_id"),
}


def query(sql, body=b""):
    host = os.getenv("CLICKHOUSE_HOST", "127.0.0.1")
    port = os.getenv("CLICKHOUSE_PORT", "8123")
    params = urlencode({"query": sql, "date_time_input_format": "best_effort",
                        "wait_end_of_query": "1", "input_format_skip_unknown_fields": "0"})
    request = Request(f"http://{host}:{port}/?{params}", data=body, headers={
        "X-ClickHouse-User": os.getenv("CLICKHOUSE_USER", "warehouse"),
        "X-ClickHouse-Key": os.getenv("CLICKHOUSE_PASSWORD", "warehouse_local"),
        "Content-Type": "application/octet-stream",
    })
    try:
        with urlopen(request, timeout=300) as response:
            return response.read().decode().strip()
    except HTTPError as exc:
        raise RuntimeError(exc.read().decode()[:2000]) from exc


def append(source, events):
    table, key = TABLES[source]
    lines = []
    for event in events:
        payload = event["payload"]
        if payload[key] != event["source_id"]:
            raise ValueError(f"Неверный ключ события {event['event_id']}")
        lines.append(orjson.dumps({**payload, "source_change_id": event["version"],
                                  "event_id": event["event_id"], "batch_id": event["batch_id"]}))
    query(f"INSERT INTO dwh.{table}_versions FORMAT JSONEachRow", b"\n".join(lines))


def rebuild(batch_id, expected):
    # The UUID comes from PostgreSQL, never from a user-supplied SQL fragment.
    for source, (table, key) in TABLES.items():
        incoming = f"SELECT * FROM dwh.{table}_versions WHERE batch_id = '{batch_id}'"
        actual = query(f"SELECT uniqExact(event_id) FROM ({incoming})")
        if int(actual) != expected.get(source, 0):
            raise RuntimeError(f"Неполная загрузка {source} в ClickHouse: {actual}")
        query(f"TRUNCATE TABLE dwh.{table}_next")
        # Choose the entire row together, including NULLs. A move to another
        # report month must also remove the old day from the public fact.
        query(f"""
            INSERT INTO dwh.{table}_next
            SELECT * FROM (SELECT * FROM dwh.{table} UNION ALL {incoming})
            ORDER BY {key}, source_change_id DESC LIMIT 1 BY {key}
        """)
    missing = query("""
        SELECT count(*) FROM dwh.fact_movement_next f
        LEFT JOIN dwh.dim_product_next p ON p.product_sk=f.product_sk
        WHERE p.product_id != f.product_id OR f.occurred_at < p.valid_from
           OR f.occurred_at >= p.valid_to
           OR f.from_warehouse_sk NOT IN (SELECT warehouse_sk FROM dwh.dim_warehouse_next)
           OR f.to_warehouse_sk NOT IN (SELECT warehouse_sk FROM dwh.dim_warehouse_next)
           OR f.supplier_sk NOT IN (SELECT supplier_sk FROM dwh.dim_supplier_next)
    """)
    if int(missing):
        raise RuntimeError(f"Движения без действующих измерений: {missing}")
    query("TRUNCATE TABLE mart.daily_turnover_next")
    query(Path(__file__).with_name("turnover.sql").read_text())
    facts = query("""
        SELECT sumIf(qty, kind='RECEIPT'), sumIf(qty, kind='SHIPMENT'),
               sumIf(qty, kind='TRANSFER'), sumIf(qty, kind='TRANSFER'),
               sumIf(ifNull(amount, 0), kind='RECEIPT'), sumIf(ifNull(amount, 0), kind='SHIPMENT'),
               count()+countIf(kind='TRANSFER') FROM dwh.fact_movement_next
    """)
    totals = query("""
        SELECT sum(receipt_qty), sum(shipment_qty), sum(transfer_in_qty), sum(transfer_out_qty),
               sum(receipt_amount), sum(shipment_amount), sum(movement_count) FROM mart.daily_turnover_next
    """)
    if totals != facts:
        raise RuntimeError(f"Не совпадают итоги фактов и витрины: {facts} / {totals}")
    for table, _ in TABLES.values():
        query(f"EXCHANGE TABLES dwh.{table} AND dwh.{table}_next")
    fault("facts")
    query("EXCHANGE TABLES mart.daily_turnover AND mart.daily_turnover_next")
    negative = query("SELECT countIf(closing_qty < 0) FROM mart.daily_stock")
    if int(negative):
        raise RuntimeError(f"Обнаружены отрицательные дневные остатки: {negative}")
