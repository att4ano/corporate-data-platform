"""Start one independent ETL worker."""
import argparse
import sys

from common import active, connect
import consumer
import extractor
import publisher


def main():
    parser = argparse.ArgumentParser(description="Складской ETL")
    parser.add_argument("worker", choices=["extractor", "publisher", "consumer"])
    parser.add_argument("--once", action="store_true", help="закончить после текущей партии")
    parser.add_argument("--size", type=int, default=4000, help="число строк в пакете")
    args = parser.parse_args()
    if not 1 <= args.size <= 10000:
        parser.error("--size должен быть от 1 до 10000")
    with connect() as db:
        lock = db.execute("SELECT pg_try_advisory_lock(714025, hashtext(%s)) AS ok", (args.worker,)).fetchone()
        if not lock["ok"]:
            sys.exit(f"{args.worker} уже запущен")
        try:
            if args.worker == "extractor":
                extractor.run(db, args.size)
            elif args.worker == "publisher":
                publisher.run(db, args.size, args.once)
            else:
                consumer.run(db, args.size, args.once)
        except Exception as exc:
            batch = active(db)
            if batch:
                db.execute("""
                    UPDATE etl.batch SET failed_stage=%s, error_message=%s WHERE batch_id=%s
                """, (args.worker, str(exc)[:2000], batch["batch_id"]))
            raise


if __name__ == "__main__":
    main()
