"""Source names, Kafka endpoints and fault injection for the acceptance run."""
import os
from zoneinfo import ZoneInfo


SOURCES = ("products", "suppliers", "warehouses", "movements")
TOPICS = {source: f"warehouse.{source}" for source in SOURCES}
BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:" + os.getenv("KAFKA_PORT", "9092"))
MOSCOW = ZoneInfo("Europe/Moscow")


def fault(point):
    if os.getenv("ETL_FAIL_AFTER") == point:
        raise RuntimeError(f"ETL_FAIL_AFTER={point}")
