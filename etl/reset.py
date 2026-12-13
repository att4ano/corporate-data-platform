import json
import subprocess
from pathlib import Path

from pipeline.config import TOPICS


SQL = Path(__file__).with_name("maintenance")
EXEC = ["docker", "compose", "exec", "-T"]
BROKER = ["--bootstrap-server", "kafka:29092"]


def kafka_offsets(position):
    lines = subprocess.check_output(
        EXEC + ["kafka", "/opt/kafka/bin/kafka-get-offsets.sh"] + BROKER
        + ["--topic", r"warehouse\..*", "--time", position], text=True,
    )
    offsets = {}
    for line in lines.splitlines():
        topic, partition, offset = line.split(":")
        if topic in TOPICS.values():
            offsets[topic, int(partition)] = int(offset)
    if {t for t, _ in offsets} != set(TOPICS.values()):
        raise RuntimeError("Доступны не все топики проекта")
    return offsets


def clear_kafka(offsets):
    partitions = [{"topic": topic, "partition": part, "offset": end}
                  for (topic, part), end in offsets.items()]
    subprocess.run(
        EXEC + ["kafka", "/opt/kafka/bin/kafka-delete-records.sh"] + BROKER
        + ["--offset-json-file", "/dev/stdin"],
        input=json.dumps({"version": 1, "partitions": partitions}), text=True, check=True,
    )
    if kafka_offsets("earliest") != offsets:
        raise RuntimeError("Kafka не подтвердила очистку всех партиций")


def reset():
    psql = EXEC + ["postgres", "psql", "-XqAt", "-U", "warehouse", "-d", "warehouse", "-v", "ON_ERROR_STOP=1"]
    with subprocess.Popen(psql, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as pg:
        pg.stdin.write((SQL / "reset_postgres.sql").read_text() + "\n")
        pg.stdin.flush()
        if pg.stdout.readline().strip() != "ready":
            raise RuntimeError("PostgreSQL не готов к очистке")
        offsets = kafka_offsets("latest")
        subprocess.run(
            EXEC + ["clickhouse", "sh", "-ec",
                    'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery'],
            input=(SQL / "reset_clickhouse.sql").read_text(), text=True, check=True,
        )
        clear_kafka(offsets)
        pg.communicate("COMMIT;\n")
        if pg.returncode:
            raise subprocess.CalledProcessError(pg.returncode, psql)
    print(f"Данные и история запусков очищены. Kafka очищена в {len(offsets)} партициях.")


if __name__ == "__main__":
    try:
        reset()
    except (RuntimeError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"Сброс не завершён. {error}") from error
