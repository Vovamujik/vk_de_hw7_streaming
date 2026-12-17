"""Независимое чтение Kafka с начала и сверка со снимком Iceberg."""

import csv
from collections import Counter
from time import monotonic

from confluent_kafka import Consumer, KafkaError, TopicPartition

from stream.broker import CONFIG, DECISION, VALIDATORS, consumer, decode
from stream.data import RESULTS, SIZE, TARGET, batch, catalog, now, write_csv


def read_topic(topic):
    reader = Consumer(
        {
            **CONFIG,
            "group.id": "go-audit",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
        }
    )
    reader.assign([TopicPartition(topic, 0, 0)])
    rows = []
    deadline = monotonic() + 60
    try:
        while monotonic() < deadline:
            msg = reader.poll(1)
            if msg is None:
                continue
            if msg.error() and msg.error().code() == KafkaError._PARTITION_EOF:
                return rows
            rows.append(decode(msg))
        raise TimeoutError(f"Не дочитан {topic}")
    finally:
        reader.close()


def check_ids(name, rows, expected):
    counts = Counter(r["vacancy_id"] for r in rows)
    missing = expected - counts.keys()
    extra = counts.keys() - expected
    duplicates = {k: v for k, v in counts.items() if v > 1}
    print(
        name,
        f"rows={len(rows)} distinct={len(counts)} missing={len(missing)}",
        f"extra={len(extra)} duplicate_ids={len(duplicates)}",
    )
    if missing or extra or duplicates:
        raise ValueError(f"{name}: {missing=}, {extra=}, {duplicates=}")


def main():
    source = batch()
    ids = {r["vacancy_id"] for r in source}
    if len(ids) != SIZE or len(source) != SIZE:
        raise ValueError("Размер исходной выборки неверный")
    table = catalog().load_table(TARGET)
    snap = table.current_snapshot().snapshot_id
    print(now(), TARGET, "snapshot", snap, "snapshots", len(table.snapshots()))
    rows = table.scan(snapshot_id=snap).to_arrow().to_pylist()
    vacancies, answers = read_topic("vacancies"), read_topic("answers")
    for name, data in [("vacancies", vacancies), ("answers", answers), ("iceberg", rows)]:
        check_ids(name, data, ids)
    for item, event, result in zip(source, vacancies, answers, strict=True):
        if any(event[k] != item[k] for k in ("vacancy_id", "name", "description")):
            raise ValueError("Нарушен порядок или изменено сообщение о вакансии")
        if result["vacancy_id"] != item["vacancy_id"]:
            raise ValueError("Нарушен порядок ответов")
    by_id = {r["vacancy_id"]: r for r in rows}
    exported = [by_id[r["vacancy_id"]] for r in source]
    if exported != answers:
        raise ValueError("Есть несовпадения по полям между answers и Iceberg")
    print("order and content: OK; answers == Iceberg: OK")
    client = consumer(DECISION)
    try:
        tp = TopicPartition("vacancies", 0)
        end = client.get_watermark_offsets(tp, timeout=15)[1]
        pos = client.committed([tp], timeout=15)[0].offset
        print(f"end={end} committed={pos} lag={end - pos}")
        if end != SIZE or pos != SIZE:
            raise ValueError("Ненулевой лаг или неверная длина топика")
    finally:
        client.close()
    path = RESULTS / "answers.csv"
    write_csv(path, exported)
    with path.open(encoding="utf-8") as file:
        reader = csv.DictReader(file)
        if reader.fieldnames != VALIDATORS["answers"].schema["required"]:
            raise ValueError("Неверные колонки CSV")
        restored = [dict(r, vacancy_id=int(r["vacancy_id"])) for r in reader]
    if restored != exported:
        raise ValueError("CSV не совпадает с таблицей")
    for column in ("grade", "work_format", "model"):
        print(column, dict(Counter(r[column] for r in exported)))
    print(now(), "CSV readback: OK", path)


if __name__ == "__main__":
    main()
