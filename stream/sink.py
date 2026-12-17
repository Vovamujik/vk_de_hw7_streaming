"""Один writer. Перед подтверждением записи в Kafka сохраняем батч в Iceberg."""

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from stream.broker import SINK, consumer, decode
from stream.data import SIZE, TARGET, catalog, now

SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=True),
    NestedField(2, "grade", StringType(), required=True),
    NestedField(3, "work_format", StringType(), required=True),
    NestedField(4, "model", StringType(), required=True),
    NestedField(5, "answered_at", StringType(), required=True),
)
BATCH_SIZE = 5


def create_table():
    db = catalog()
    db.create_namespace_if_not_exists("streaming")
    if db.table_exists(TARGET):
        raise RuntimeError(f"Таблица {TARGET} уже существует. Для нового опыта задайте другой HW7_NAME.")
    table = db.create_table(TARGET, schema=SCHEMA)
    print(now(), "created", TARGET, table.metadata.table_uuid)


def main():
    table = catalog().load_table(TARGET)
    saved = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    source = consumer(SINK)
    source.subscribe(["answers"])
    print(now(), "start", SINK, TARGET, "saved", len(saved))
    pending = {}
    try:
        while len(saved) < SIZE:
            msg = source.poll(1)
            if msg is None:
                continue
            row = decode(msg)
            key = row["vacancy_id"]
            if key not in saved:
                pending.setdefault(key, row)
            if len(pending) < BATCH_SIZE and len(saved) + len(pending) < SIZE:
                continue
            table.append(pa.Table.from_pylist(list(pending.values()), schema=SCHEMA.as_arrow()))
            saved.update(pending)
            source.commit(message=msg, asynchronous=False)
            print(
                now(),
                f"saved={len(saved)} snapshot={table.current_snapshot().snapshot_id}",
                f"next_offset={msg.offset() + 1}",
                "ids",
                *pending,
                flush=True,
            )
            pending.clear()
    finally:
        source.close()


if __name__ == "__main__":
    main()
