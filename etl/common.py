"""Shared connection settings, durable batch state and fault injection."""
import json
import os
from decimal import Decimal
from functools import partial
from zoneinfo import ZoneInfo

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import set_json_loads


SOURCES = ("products", "suppliers", "warehouses", "movements")
TOPICS = {source: f"warehouse.{source}" for source in SOURCES}
BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:" + os.getenv("KAFKA_PORT", "9092"))
MOSCOW = ZoneInfo("Europe/Moscow")


def connect():
    db = psycopg.connect(
        host=os.getenv("PGHOST", "127.0.0.1"), port=os.getenv("PGPORT", "5432"),
        dbname=os.getenv("PGDATABASE", "warehouse"), user=os.getenv("PGUSER", "warehouse"),
        password=os.getenv("PGPASSWORD", os.getenv("POSTGRES_PASSWORD", "warehouse")),
        options="-c timezone=UTC", autocommit=True, row_factory=dict_row,
    )
    set_json_loads(partial(json.loads, parse_float=Decimal), db)
    return db


def active(db):
    return db.execute("SELECT * FROM etl.batch_log WHERE status <> 'COMPLETED'").fetchone()


def fault(point):
    if os.getenv("ETL_FAIL_AFTER") == point:
        raise RuntimeError(f"ETL_FAIL_AFTER={point}")


def advance(db, batch_id, current, target):
    result = db.execute("""
        UPDATE etl.batch SET stage = %s, error_message = NULL, failed_stage = NULL
        WHERE batch_id = %s AND stage = %s
    """, (target, batch_id, current))
    if result.rowcount != 1:
        raise RuntimeError(f"Неожиданное состояние партии {batch_id}, ожидалось {current}")
    print(batch_id, target, flush=True)
