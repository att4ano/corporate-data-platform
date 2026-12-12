"""Start one independent ETL worker."""
import argparse
import sys

from pipeline import attempts
from pipeline.postgres import active, connect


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
        # A restarted worker joins the same batch. A live worker picks up
        # subsequent attempts opened by Extractor, never one per poll.
        batch = active(db)
        if batch and batch["status"] in attempts.STAGES[args.worker]:
            attempts.begin(db, batch["batch_id"])
        try:
            if args.worker == "extractor":
                from pipeline.extractor import worker as extractor

                extractor.run(db, args.size)
            elif args.worker == "publisher":
                from pipeline.publisher import worker as publisher

                publisher.run(db, args.size, args.once)
            else:
                from pipeline.consumer import worker as consumer
                from pipeline.loader.service import BatchLoader

                consumer.run(BatchLoader(db), args.size, args.once)
        except (Exception, KeyboardInterrupt) as exc:
            attempts.fail(db, args.worker, exc)
            raise


if __name__ == "__main__":
    main()
