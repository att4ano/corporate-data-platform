"""CLI for running report queries and checking results against PostgreSQL."""
import argparse
from datetime import date

from pipeline.postgres import connect
from reporting.queries import benchmark, examples


def main():
    parser = argparse.ArgumentParser(description="Складская аналитика и проверка данных")
    parser.add_argument("task", choices=("analytics", "benchmark", "plans", "audit", "trace"))
    parser.add_argument("--start", type=date.fromisoformat, default=date(2024, 1, 1))
    parser.add_argument("--end", type=date.fromisoformat, default=date(2026, 1, 1))
    parser.add_argument("--as-of", type=date.fromisoformat, default=date(2024, 1, 15))
    parser.add_argument("--warehouse", type=int, default=1)
    parser.add_argument("--product", type=int, default=1)
    parser.add_argument("--movement", type=int, default=1)
    parser.add_argument("--query", type=int, choices=range(1, 11))
    parser.add_argument("--limit", type=int, default=5, help="строк на запрос, 0 — все")
    args = parser.parse_args()
    if args.end <= args.start or args.limit < 0 or min(args.product, args.warehouse, args.movement) < 1:
        parser.error("Нужны start < end, положительные ключи и неотрицательный лимит")
    period = dict(start=args.start, end=args.end)
    if args.task == "analytics":
        examples(dict(**period, as_of=args.as_of, warehouse=args.warehouse, product=args.product),
                 args.query, args.limit)
        return
    with connect() as db:
        if args.task == "benchmark":
            benchmark(db, period)
        elif args.task == "plans":
            from reporting.plans import explain
            explain(db)
        else:
            from reporting.validation import audit, trace
            if args.task == "audit":
                audit(db)
            else:
                trace(db, args.movement)


if __name__ == "__main__":
    main()
