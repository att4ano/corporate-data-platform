"""Validate Kafka envelopes and commit offsets only after successful delivery."""
import os

import orjson
from confluent_kafka import Consumer, KafkaException, TopicPartition

from ..config import BROKERS, TOPICS


def decode(messages):
    events = []
    offsets = {}
    for message in messages:
        if message.error():
            raise KafkaException(message.error())
        event = orjson.loads(message.value())
        source, key = event["source_table"], event["source_id"]
        identity = f"{source}:{key}:{event['version']}"
        if (TOPICS[source] != message.topic() or message.key() != str(key).encode()
                or event["event_id"] != identity):
            raise ValueError(f"Некорректный ключ или топик {identity}")
        events.append(event)
        offsets[message.topic(), message.partition()] = message.offset() + 1
    positions = [TopicPartition(topic, part, offset) for (topic, part), offset in offsets.items()]
    return events, positions


def run(loader, size, once):
    client = Consumer({"bootstrap.servers": BROKERS, "group.id": os.getenv("KAFKA_GROUP", "warehouse-dwh"),
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "auto.offset.reset": "earliest", "max.poll.interval.ms": 900000})
    client.subscribe(list(TOPICS.values()))
    try:
        while True:
            messages = client.consume(num_messages=size, timeout=1.0)
            if messages:
                events, offsets = decode(messages)
                loader.load(events)
                committed = client.commit(offsets=offsets, asynchronous=False)
                for part in committed:
                    if part.error:
                        raise KafkaException(part.error)
            if loader.reconcile() and once:
                return
    finally:
        client.close()
