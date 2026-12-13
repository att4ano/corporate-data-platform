import json
import platform
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from statistics import median
from time import perf_counter_ns

from pipeline.clickhouse.client import query

ROOT = Path(__file__).resolve().parents[2] / "analytics"

REPORTS = {
    1: (
        "Какие товары чаще всего участвуют в складских операциях?",
        "Выбираем 10 товаров с наибольшим числом поступлений, отгрузок и перемещений (`movements`). "
        "Одна строка на 100 штук считается одним движением.",
    ),
    2: (
        "У каких товаров самый низкий денежный оборот?",
        "Для каждого товара складываем стоимость поступлений и отгрузок в рублях (`rub`). "
        "Показываем 10 наименьших значений, включая товары без оборота.",
    ),
    3: (
        "Как менялись поступления и отгрузки по месяцам?",
        "`receipts` и `shipments` показывают, сколько штук приняли и отгрузили. "
        "`receipt_delta` и `shipment_delta` — разница с предыдущим месяцем. В первом месяце сравнения нет.",
    ),
    4: (
        "В какие месяцы отгружали больше всего товара?",
        "Сравниваем месяцы по количеству отгруженных штук (`units`) отдельно для каждого года. "
        "Месяц с наибольшим объёмом получает `annual_rank = 1`.",
    ),
    5: (
        "Сколько штук в среднем приходится на одно движение?",
        "Считаем среднее количество (`avg_qty`) отдельно для поступлений (`RECEIPT`), "
        "отгрузок (`SHIPMENT`) и перемещений между складами (`TRANSFER`).",
    ),
    6: (
        "Как менялась закупочная цена товара № {product}?",
        "Сравниваем цену за штуку (`unit_price`) с ценой предыдущего поступления (`previous`). "
        "Положительное значение `change_rub` означает рост цены в рублях, отрицательное — снижение.",
    ),
    7: (
        "Сколько товара и на какую сумму поставил каждый поставщик?",
        "Для каждого поставщика суммируем поступления на все склады. "
        "`units` — количество штук, `rub` — общая стоимость поставок в рублях.",
    ),
    8: (
        "Сколько единиц товара № {product} осталось на складе № {warehouse}?",
        "`on_date` — остаток в штуках на конец {as_of:%d.%m.%Y}. "
        "`latest` — остаток на последнюю дату в хранилище (`last_day`).",
    ),
    9: (
        "Каких товаров на складе № {warehouse} хватит меньше чем на три дня?",
        "На {as_of:%d.%m.%Y} оцениваем запас в днях (`days_left`). "
        "Для этого делим остаток (`closing_qty`) на среднесуточную отгрузку за последние 7 дней (`per_day`).",
    ),
    10: (
        "Какую долю отгрузок выполняет каждый склад?",
        "Для каждого месяца считаем, сколько штук отгрузил склад (`units`) и какой это процент "
        "от отгрузок всех складов (`share_pct`). Если отгрузок не было, доля равна `NULL`.",
    ),
}


def sql(system, number):
    path, = (ROOT / system).glob(f"{number:02}_*.sql")
    return path.read_text()


def clickhouse(statement, params):
    data = query(statement + " FORMAT JSONEachRow", parameters=params)
    return [json.loads(line, parse_float=Decimal) for line in data.splitlines()]


def examples(params, number, limit):
    print("# Складская аналитика · ClickHouse")
    if number not in (8, 9):
        label = "Период" if number else "Период для отчётов № 1–7 и 10"
        last_day = params["end"] - timedelta(days=1)
        print(f"\n{label} с {params['start']:%d.%m.%Y} по {last_day:%d.%m.%Y} включительно (Москва).")
    for i in [number] if number else REPORTS:
        title, description = REPORTS[i]
        print(f"\n## № {i}. {title.format(**params)}\n")
        print(description.format(**params))
        rows = clickhouse(sql("clickhouse", i), params)
        if not rows:
            print("\nПо выбранным условиям нет данных.")
            continue
        if i == 8 and rows[0]["last_day"] is None:
            print("\nДля этого товара на выбранном складе пока нет истории остатков.")
        print("\n| " + " | ".join(rows[0]) + " |")
        print("|" + "---|" * len(rows[0]))
        for row in rows[:limit or None]:
            print("| " + " | ".join("NULL" if v is None else str(v) for v in row.values()) + " |")
        if 0 < limit < len(rows):
            print(f"\nПоказано {limit} из {len(rows)} строк.")


def snapshot(db):
    batch = db.execute("""
        SELECT batch_id, high_id, stage, rows_read, rows_rejected, rows_loaded,
               (SELECT last_id FROM oltp.change_clock) AS current_id
        FROM etl.batch WHERE upper_bound IS NOT NULL ORDER BY created_at DESC LIMIT 1
    """).fetchone()
    if not batch or batch["stage"] != "COMPLETED" or batch["high_id"] != batch["current_id"]:
        raise RuntimeError(f"Сначала завершите ETL, источник и DWH должны быть на одной ревизии. {batch}")
    return batch


def check_rows(pg, ch):
    if len(pg) != len(ch):
        raise ValueError(f"Разное число строк {len(pg)} / {len(ch)}")
    for left, right in zip(pg, ch):
        normalized = {k: Decimal(right[k]) if isinstance(v, (int, Decimal)) else right[k]
                      for k, v in left.items()}
        if left != normalized:
            raise ValueError((left, right))


def benchmark(db, params):
    batch = snapshot(db)
    n = db.execute("SELECT count(*) n FROM oltp.stock_line").fetchone()["n"]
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
