# /// script
# requires-python = ">=3.10"
# dependencies = ["psycopg[binary]==3.3.6"]
# ///
import argparse
import os
import sys
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import psycopg

from catalog import prepare_catalog
from simulation import generate_chunk


CHUNK_ROWS = 4_000
MOSCOW = ZoneInfo("Europe/Moscow")
FIRST_DAY = date(1970, 1, 1)
LAST_DAY = FIRST_DAY + timedelta(days=65_535)


def arguments():
    parser = argparse.ArgumentParser(description="Генератор операций склада")
    modes = parser.add_subparsers(dest="mode", required=True)
    initial = modes.add_parser("initial", help="создать справочники и историю в пустой OLTP")
    initial.add_argument("--start-date", type=date.fromisoformat, default=date(2024, 1, 1))
    initial.set_defaults(batch=0)
    increment = modes.add_parser("increment", help="продолжить историю новой порцией")
    increment.add_argument("--batch", required=True, type=int, help="номер порции, начиная с 1")
    for mode, rows, days in ((initial, 500_000, 730), (increment, 10_000, 7)):
        mode.add_argument("--seed", type=int, default=42, help="начальное значение ГПСЧ")
        mode.add_argument("--movements", type=int, default=rows, help="число корректных движений")
        mode.add_argument("--invalid", type=int, default=0, help="дополнительные ошибочные строки для проверки карантина")
        mode.add_argument("--days", type=int, default=days, help="длительность моделируемого периода")
    args = parser.parse_args()
    if args.days < 1 or args.movements < 1:
        parser.error("--days и --movements должны быть положительными")
    if not 0 <= args.invalid <= 2**31 - 1:
        parser.error("--invalid должен быть от 0 до 2147483647")
    if args.mode == "increment" and args.batch < 1:
        parser.error("--batch для increment должен быть не меньше 1")
    return args


def reserve_revision(cur):
    cur.execute("UPDATE oltp.change_clock SET last_id = last_id + 1 WHERE singleton RETURNING last_id")
    return cur.fetchone()[0]


def period_end(start, days):
    return (start.astimezone(MOSCOW) + timedelta(days=days)).astimezone(timezone.utc)


def open_run(cur, args):
    requested_start = None
    if args.mode == "initial":
        requested_start = datetime.combine(args.start_date, time.min, MOSCOW)
    cur.execute("""
        SELECT seed, starts_at, ends_at, target_rows, rows_done
        FROM generator.run WHERE batch_no = %s
    """, (args.batch,))
    existing = cur.fetchone()
    if existing is not None:
        seed, start, end, target, progress = existing
        same_period = end == period_end(start, args.days) or end - start == timedelta(days=args.days)
        if (seed != args.seed or target != args.movements or not same_period
                or (requested_start is not None and requested_start != start)):
            raise ValueError(f"Порция {args.batch} уже существует с другими параметрами.")
        return start, end, progress

    revision = reserve_revision(cur)
    if args.batch == 0:
        cur.execute("""
            SELECT EXISTS (SELECT FROM oltp.category) OR EXISTS (SELECT FROM oltp.product)
                OR EXISTS (SELECT FROM oltp.supplier) OR EXISTS (SELECT FROM oltp.warehouse)
                OR EXISTS (SELECT FROM oltp.stock_document)
        """)
        if cur.fetchone()[0]:
            raise ValueError("Initial требует пустой OLTP. В источнике уже есть данные.")
        start = requested_start.astimezone(timezone.utc)
    else:
        cur.execute("""
            SELECT ends_at FROM generator.run
            WHERE batch_no = %s AND rows_done = target_rows
        """, (args.batch - 1,))
        previous = cur.fetchone()
        if previous is None:
            raise ValueError(f"Сначала завершите предыдущую порцию {args.batch - 1}.")
        cur.execute("SELECT max(occurred_at) FROM oltp.stock_document")
        last_event = cur.fetchone()[0]
        start = previous[0]
        if last_event is not None and last_event >= start:
            start = last_event + timedelta(microseconds=1)
    end = period_end(start, args.days)
    last_day = (end - timedelta(microseconds=1)).astimezone(MOSCOW).date()
    if start.astimezone(MOSCOW).date() < FIRST_DAY or last_day > LAST_DAY:
        raise ValueError(f"Период выходит за границы календаря ClickHouse ({FIRST_DAY} — {LAST_DAY}).")
    cur.execute("""
        INSERT INTO generator.run (batch_no, seed, starts_at, ends_at, target_rows)
        VALUES (%s, %s, %s, %s, %s)
    """, (args.batch, args.seed, start, end, args.movements))
    prepare_catalog(cur, args.batch, args.seed, start, revision)
    return start, end, 0


def write_documents(cur, documents, balances, revision):
    with cur.copy("""
        COPY oltp.stock_document
            (document_no, kind, occurred_at, from_warehouse_id, to_warehouse_id, supplier_id, created_at, change_id)
        FROM STDIN
    """) as writer:
        for doc in documents:
            writer.write_row((doc.number, doc.kind, doc.occurred_at, doc.from_id, doc.to_id,
                              doc.supplier_id, doc.occurred_at, revision))
    cur.execute("SELECT document_no, document_id FROM oltp.stock_document WHERE change_id = %s",
                (revision,))
    ids = dict(cur.fetchall())
    touched = set()
    with cur.copy("""
        COPY oltp.stock_line (document_id, line_no, product_id, qty, unit_price, created_at, change_id)
        FROM STDIN
    """) as writer:
        for doc in documents:
            for number, line in enumerate(doc.lines, 1):
                writer.write_row((ids[doc.number], number, line.product_id, line.qty,
                                  line.unit_price, doc.occurred_at, revision))
                for warehouse in (doc.from_id, doc.to_id):
                    if warehouse is not None:
                        touched.add((warehouse, line.product_id))

    cur.executemany("""
        INSERT INTO oltp.stock_balance (warehouse_id, product_id, on_hand_qty, change_id)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (warehouse_id, product_id) DO UPDATE
        SET on_hand_qty = EXCLUDED.on_hand_qty, change_id = EXCLUDED.change_id, modified_at = EXCLUDED.modified_at
    """, [(wh, product, balances[wh, product], revision) for wh, product in touched])


def add_invalid_lines(cur, batch, count, occurred_at, warehouse, supplier, product):
    """Один тестовый документ на порцию. Ошибочные позиции не меняют остатки."""
    number = f"WH-{batch:06d}-DEMO"
    cur.execute("""
        SELECT count(*) FROM oltp.stock_document JOIN oltp.stock_line USING (document_id)
        WHERE document_no = %s
    """, (number,))
    existing = cur.fetchone()[0]
    if existing:
        if existing != count:
            raise ValueError(f"Для порции {batch} уже задано INVALID={existing}. Используйте следующую порцию.")
        return False

    revision = reserve_revision(cur)
    cur.execute("""
        INSERT INTO oltp.stock_document
            (document_no, kind, occurred_at, to_warehouse_id, supplier_id, created_at, change_id)
        VALUES (%s, 'RECEIPT', %s, %s, %s, %s, %s) RETURNING document_id
    """, (number, occurred_at, warehouse, supplier, occurred_at, revision))
    document_id = cur.fetchone()[0]
    with cur.copy("""
        COPY oltp.stock_line (document_id, line_no, product_id, qty, unit_price, created_at, change_id)
        FROM STDIN
    """) as writer:
        for i in range(1, count + 1):
            # В каждой позиции нарушаем ровно одно правило.
            if i % 3 == 1:
                line_no, qty, price = i, 0, 100
            elif i % 3 == 2:
                line_no, qty, price = i, 1, 0
            else:
                line_no, qty, price = -i, 1, 100
            writer.write_row((document_id, line_no, product, qty, price, occurred_at, revision))
    return True


def generate(conn, args):
    locked = conn.execute("SELECT pg_try_advisory_lock(714025, 1)").fetchone()[0]
    if not locked:
        raise ValueError("Другой экземпляр генератора уже работает с этой базой.")
    with conn.transaction(), conn.cursor() as cur:
        start, end, progress = open_run(cur, args)
    print(f"Порция {args.batch}, seed={args.seed}, {start.isoformat()} — {end.isoformat()}, "
          f"готово {progress}/{args.movements}", flush=True)
    if progress == args.movements and not args.invalid:
        return

    products = [r[0] for r in conn.execute("""
        SELECT p.product_id
        FROM oltp.product p JOIN oltp.product_version v USING (product_id)
        GROUP BY p.product_id
        HAVING range_agg(tstzrange(v.valid_from, v.valid_to)) @> tstzrange(%s, %s)
        ORDER BY p.sku
    """, (start, end))]
    warehouses = [r[0] for r in conn.execute("SELECT warehouse_id FROM oltp.warehouse ORDER BY warehouse_code")]
    suppliers = [r[0] for r in conn.execute("SELECT supplier_id FROM oltp.supplier ORDER BY supplier_code")]
    while progress < args.movements:
        count = min(CHUNK_ROWS, args.movements - progress)
        with conn.transaction(), conn.cursor() as cur:
            revision = reserve_revision(cur)
            cur.execute("SELECT warehouse_id, product_id, on_hand_qty FROM oltp.stock_balance WHERE on_hand_qty > 0")
            balances = {(wh, product): qty for wh, product, qty in cur}
            docs = generate_chunk(seed=args.seed, batch=args.batch, offset=progress, count=count,
                                  total=args.movements, start=start, end=end, products=products,
                                  warehouses=warehouses, suppliers=suppliers, balances=balances)
            write_documents(cur, docs, balances, revision)
            cur.execute("UPDATE generator.run SET rows_done = %s WHERE batch_no = %s",
                        (progress + count, args.batch))
        progress += count
        if progress == args.movements or progress % 40_000 == 0:
            print(f"Порция {args.batch}: сохранено {progress}/{args.movements} движений", flush=True)

    if args.invalid:
        with conn.transaction(), conn.cursor() as cur:
            added = add_invalid_lines(cur, args.batch, args.invalid, start, warehouses[0], suppliers[0], products[0])
        action = "добавлены" if added else "уже существуют"
        print(f"Порция {args.batch}, тестовые строки для карантина ({args.invalid}) {action}", flush=True)


def main():
    args = arguments()
    try:
        with psycopg.connect(
            host=os.getenv("PGHOST", "127.0.0.1"), port=os.getenv("PGPORT", "5432"),
            dbname=os.getenv("PGDATABASE", "warehouse"), user=os.getenv("PGUSER", "warehouse"),
            password=os.getenv("PGPASSWORD", os.getenv("POSTGRES_PASSWORD", "warehouse")),
            options="-c timezone=UTC", autocommit=True,
        ) as conn:
            generate(conn, args)
    except (ValueError, OverflowError, psycopg.Error) as exc:
        sys.exit(f"Ошибка генерации: {exc}")


if __name__ == "__main__":
    main()
