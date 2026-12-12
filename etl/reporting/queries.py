"""Execute the parameterised report SQL. Keep both database clients outside the ETL workers."""
import json
import platform
from decimal import Decimal
from pathlib import Path
from statistics import median
from time import perf_counter_ns

from pipeline.clickhouse.client import query

ROOT = Path(__file__).resolve().parents[2] / "analytics"


def sql(system, number):
    path, = (ROOT / system).glob(f"{number:02}_*.sql")
    return path.read_text()


def clickhouse(statement, params):
    data = query(statement + " FORMAT JSONEachRow", parameters=params)
    return [json.loads(line, parse_float=Decimal) for line in data.splitlines()]


def examples(params, number, limit):
    print("# Результаты ClickHouse\n")
    print(" ".join(f"`{key}={value}`" for key, value in params.items()))
    for i in [number] if number else range(1, 11):
        rows = clickhouse(sql("clickhouse", i), params)
        print(f"\n## № {i} · строк {len(rows)}\n")
        if rows:
            print("| " + " | ".join(rows[0]) + " |")
            print("|" + "---|" * len(rows[0]))
            for row in rows[:limit or None]:
                print("| " + " | ".join("NULL" if v is None else str(v) for v in row.values()) + " |")


def snapshot(db):
    batch = db.execute("""
        SELECT batch_id, high_id, status, rows_read, rows_rejected, rows_loaded,
               (SELECT last_id FROM oltp.change_clock) AS current_id
        FROM etl.batch_log ORDER BY started_at DESC LIMIT 1
    """).fetchone()
    if not batch or batch["status"] != "COMPLETED" or batch["high_id"] != batch["current_id"]:
        raise RuntimeError(f"Сначала завершите ETL, источник и DWH должны быть на одной ревизии. {batch}")
    return batch


def check_rows(pg, ch):
    if len(pg) != len(ch):
        raise ValueError(f"Разное число строк {len(pg)} / {len(ch)}")
    for left, right in zip(pg, ch):
        # ClickHouse quotes 64-bit IDs. Compare quantities and kopecks as exact numbers.
        normalized = {k: Decimal(right[k]) if isinstance(v, (int, Decimal)) else right[k]
                      for k, v in left.items()}
        if left != normalized:
            raise ValueError((left, right))


def benchmark(db, params):
    batch = snapshot(db)
    n = db.execute("SELECT count(*) n FROM oltp.v_stock_movement").fetchone()["n"]
    if not n or query("SELECT count(), uniqExact(movement_id) FROM dwh.fact_movement") != f"{n}\t{n}":
        raise RuntimeError("Проверьте число и уникальность движений")
    print("# Сравнение запросов\n")
    print(f"Партия `{batch['batch_id']}`, ревизия {batch['high_id']}, движений {n} в каждой БД.")
    print(f"Период [{params['start']}, {params['end']}), Europe/Moscow.")
    print(f"Клиент {platform.system()} {platform.machine()}, Python {platform.python_version()}.")
    pg = db.execute("""SELECT current_setting('server_version') AS version,
        current_setting('max_parallel_workers_per_gather') AS parallel,
        current_setting('shared_buffers') AS buffers, current_setting('work_mem') AS work_mem""").fetchone()
    ch = query("SELECT version(), getSetting('max_threads'), getSetting('use_query_cache')").split("\t")
    print(f"PostgreSQL {pg['version']}, max_parallel_workers_per_gather={pg['parallel']}, "
          f"shared_buffers={pg['buffers']}, work_mem={pg['work_mem']}.")
    print(f"ClickHouse {ch[0]}, max_threads={ch[1]}, use_query_cache={ch[2]}.")
    print("\nВремя в мс. Первая пара прогревочная. Проверка всех строк после каждой пары.\n")
    print("| № | СУБД | Строк | Прогрев | 1 | 2 | 3 | 4 | 5 | Медиана |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for i in (1, 5, 7):
        statements = {s: sql(s, i) for s in ("postgres", "clickhouse")}
        times = {s: [] for s in statements}
        for rep in range(6):
            for system in reversed(statements) if rep % 2 else statements:
                start = perf_counter_ns()
                if system == "postgres":
                    left = db.execute(statements[system], params, prepare=False).fetchall()
                else:
                    right = clickhouse(statements[system], params)
                times[system].append((perf_counter_ns() - start) / 1e6)
            check_rows(left, right)
        for system, values in times.items():
            timings = " | ".join(f"{ms:.3f}" for ms in [*values, median(values[1:])])
            print(f"| {i} | {system} | {len(left)} | {timings} |")
    if snapshot(db) != batch:
        raise RuntimeError("Во время сравнения изменились данные")
    print("\nОтветы совпали во всех 18 парах, граница загрузки не изменилась.")
