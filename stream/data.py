"""ДЗ 6 и ДЗ 7 используют один каталог lakehouse."""

import csv
import json
import os
from datetime import datetime
from pathlib import Path

WAREHOUSE = Path(os.getenv("HW6_WAREHOUSE", "~/Documents/vk6/warehouse")).expanduser().resolve()
OUT = Path(os.getenv("RUN_DIR", "runs/local"))
LOGS = OUT / "logs"
RESULTS = OUT / "results"
BATCH = OUT / "batch.jsonl"
SILVER = "silver.go_vacancies"
TARGET = "streaming." + os.getenv("HW7_NAME", "go_answers")
SIZE = 150


def now():
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def catalog():
    from pyiceberg.catalog.sql import SqlCatalog

    db = WAREHOUSE / "catalog.db"
    if not db.is_file():
        raise FileNotFoundError(f"Нет каталога ДЗ 6: {db}. Укажите HW6_WAREHOUSE.")
    return SqlCatalog("lakehouse", uri=f"sqlite:///{db}", warehouse=WAREHOUSE.as_uri())


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def batch():
    return [json.loads(line) for line in BATCH.read_text().splitlines()]


def select(rows):
    ordered = sorted(rows, key=lambda x: (x["published_at"], x["vacancy_id"]), reverse=True)
    unique = {}
    for row in ordered:
        unique.setdefault(row["description"], row)
    return list(unique.values())


def prepare():
    import hashlib

    table = catalog().load_table(SILVER)
    snap = table.current_snapshot().snapshot_id
    rows = (
        table.scan(snapshot_id=snap, selected_fields=("vacancy_id", "name", "description", "published_at"))
        .to_arrow()
        .to_pylist()
    )
    unique = select(rows)
    selected = unique[:SIZE]
    if len({r["vacancy_id"] for r in selected}) != SIZE or not all(r["description"] for r in selected):
        raise ValueError("Нужно 150 разных ID с непустыми описаниями")
    RESULTS.mkdir(parents=True, exist_ok=True)
    LOGS.mkdir(parents=True, exist_ok=True)
    with BATCH.open("w", encoding="utf-8") as f:
        for row in selected:
            print(json.dumps(row, ensure_ascii=False, default=str), file=f)
    write_csv(
        RESULTS / "selection.csv",
        [
            dict(
                position=i,
                vacancy_id=r["vacancy_id"],
                published_at=r["published_at"],
                chars=len(r["description"]),
                description_sha256=hashlib.sha256(r["description"].encode()).hexdigest(),
            )
            for i, r in enumerate(selected, 1)
        ],
    )
    print(f"{now()} table={SILVER} snapshot={snap} rows={len(rows)} unique_descriptions={len(unique)}")
    print(f"order=published_at DESC, vacancy_id DESC; selected={len(selected)}")
    for pos in (0, -1):
        row = selected[pos]
        print(row["published_at"], row["vacancy_id"])


if __name__ == "__main__":
    prepare()
