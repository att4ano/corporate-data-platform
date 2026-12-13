import json
import os
from decimal import Decimal
from functools import partial
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import set_json_loads


STAGED_MOVEMENTS = Path(__file__).with_name("staged_movements.sql").read_text()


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
    return db.execute("""
        SELECT batch_id, stage AS status, high_id, upper_bound, rows_rejected, rows_published, rows_loaded,
               rows_read - rows_rejected AS expected_events
        FROM etl.batch WHERE upper_bound IS NOT NULL AND stage <> 'COMPLETED'
    """).fetchone()


def advance(db, batch_id, current, target):
    result = db.execute("""
        UPDATE etl.batch SET stage = %s, error_message = NULL, failed_stage = NULL
        WHERE batch_id = %s AND stage = %s
    """, (target, batch_id, current))
    if result.rowcount != 1:
        raise RuntimeError(f"Неожиданное состояние партии {batch_id}, ожидалось {current}")
    print(batch_id, target, flush=True)
