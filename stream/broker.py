"""Два топика по одной партиции. Ключ — десятичная запись vacancy_id."""

import json
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from jsonschema import Draft202012Validator, FormatChecker

from stream.data import now

CONFIG = {"bootstrap.servers": "127.0.0.1:19092"}
DECISION = "go-decision-v1"
SINK = "go-iceberg-v1"
VALIDATORS = {
    topic: Draft202012Validator(
        json.loads(Path(f"schemas/{topic}.json").read_text()), format_checker=FormatChecker()
    )
    for topic in ["vacancies", "answers"]
}


def encode(topic, row):
    VALIDATORS[topic].validate(row)
    return json.dumps(row, ensure_ascii=False).encode()


def decode(msg):
    if msg.error():
        raise KafkaException(msg.error())
    row = json.loads(msg.value())
    VALIDATORS[msg.topic()].validate(row)
    if msg.key() != str(row["vacancy_id"]).encode():
        raise ValueError(f"Ключ не соответствует vacancy_id на offset {msg.offset()}")
    return row


def consumer(group):
    return Consumer(
        {
            **CONFIG,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "session.timeout.ms": 15000,
        }
    )


def setup():
    admin = AdminClient(CONFIG)
    topics = admin.list_topics(timeout=20).topics
    new = [
        NewTopic(name, num_partitions=1, replication_factor=1) for name in VALIDATORS if name not in topics
    ]
    if new:
        for future in admin.create_topics(new).values():
            future.result(timeout=30)
    client = consumer("go-check")
    try:
        for topic in VALIDATORS:
            meta = client.list_topics(topic, timeout=15).topics[topic]
            low, high = client.get_watermark_offsets(TopicPartition(topic, 0), timeout=15)
            print(now(), topic, "partitions", len(meta.partitions), "low", low, "high", high)
            if high != 0 or len(meta.partitions) != 1:
                raise RuntimeError(f"Для нового прогона нужен пустой топик {topic} с одной партицией")
    finally:
        client.close()


if __name__ == "__main__":
    setup()
