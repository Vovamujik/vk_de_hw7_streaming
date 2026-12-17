"""Пересчёт показателей по сохранённым CSV и журналам, без запущенных сервисов."""

import csv
import json
import re
import sys
from datetime import datetime
from pathlib import Path

from stream.data import OUT, SIZE
from stream.model import merge


def load(path):
    with path.open(encoding="utf-8") as file:
        return list(csv.DictReader(file))


def check(ok, detail):
    if not ok:
        raise ValueError(detail)


def time_of(line):
    return datetime.fromisoformat(line.split()[0])


def experiment(rows, longest):
    check([r["vacancy_id"] for r in rows] == longest, "Исследованы не 20 самых длинных текстов")
    for r in rows:
        parts = r["votes"].split("|")
        check(len(parts) == int(r["n_parts"]) and merge(parts) == r["merged"], "Ошибка объединения")
        check(int(r["changed"]) == (r["whole"] != r["merged"]), "Ошибка подсчёта изменений")
    whole = sum(float(r["whole_s"]) for r in rows)
    parts = sum(float(r["parts_s"]) for r in rows)
    return {
        "whole_seconds": round(whole, 4),
        "parts_seconds": round(parts, 4),
        "time_ratio": round(parts / whole, 4),
        "part_requests": sum(int(r["n_parts"]) for r in rows),
        "changed": sum(int(r["changed"]) for r in rows),
        "whole_matches": sum(r["whole"] == r["reference"] for r in rows),
        "merged_matches": sum(r["merged"] == r["reference"] for r in rows),
    }


def summarize(root):
    results, logs = root / "results", root / "logs"
    selection = load(results / "selection.csv")
    ids = [r["vacancy_id"] for r in selection]
    check(len(ids) == len(set(ids)) == SIZE, "Ошибочный размер выборки")
    check(len({r["description_sha256"] for r in selection}) == SIZE, "Повтор описания")
    check(
        sorted(selection, key=lambda x: (x["published_at"], int(x["vacancy_id"])), reverse=True)
        == selection,
        "Нарушена сортировка",
    )
    by_size = sorted(selection, key=lambda r: (int(r["chars"]), int(r["vacancy_id"])), reverse=True)
    longest = [r["vacancy_id"] for r in by_size[:20]]
    test = load(results / "experiment.csv")
    answers = load(results / "answers.csv")
    check([r["vacancy_id"] for r in answers] == ids, "CSV не совпадает с выборкой по ID или порядку")
    labels = {r["vacancy_id"]: r["reference"] for r in test if r["reference"]}
    sent = [line for line in (logs / "producer.log").read_text().splitlines() if " vacancy_id=" in line]
    check([int(line.split("offset=")[1]) for line in sent] == list(range(SIZE)), "Разрыв отправок")
    decision = (logs / "decision.log").read_text().splitlines()
    done = [line for line in decision if " committed=" in line]
    reads = [line for line in decision if " read offset=" in line]
    for lines in (sent, done):
        check([re.search(r"vacancy_id=(\d+)", line)[1] for line in lines] == ids, "Пропуск в журнале")
    offsets = [int(re.search(r"committed=(\d+)", line)[1]) for line in done]
    check(offsets == list(range(1, SIZE + 1)), "Разрыв подтверждений")
    events = (logs / "run.log").read_text().splitlines()
    (kill,) = [time_of(line) for line in events if " SIGKILL " in line and "returncode -9" in line]
    launch = [time_of(line) for line in events if " launch " in line]
    pause = (launch[1] - kill).total_seconds()
    before = [line for line in done if time_of(line) < kill]
    point = len(before)
    read_ids = [re.search(r"vacancy_id=(\d+)", line)[1] for line in reads]
    check(read_ids == ids[: point + 1] + ids[point:], "Неверная позиция возобновления")
    check(pause >= 120 and 70 <= point <= 80, "Проверьте момент или длительность остановки")
    active = (
        time_of(before[-1]) - time_of(reads[0]) + (time_of(done[-1]) - time_of(reads[point + 1]))
    ).total_seconds()
    writes = [line for line in (logs / "sink.log").read_text().splitlines() if " saved=" in line]
    check([key for line in writes for key in line.split(" ids ")[1].split()] == ids, "Пропуск в sink.log")
    last_write = time_of(writes[-1])
    elapsed = (last_write - time_of(sent[0])).total_seconds()
    lag = load(results / "lag.csv")
    check(
        int(lag[0]["lag"]) == SIZE and int(lag[-1]["lag"]) == int(lag[-1]["remaining"]) == 0,
        "Неверные границы лага",
    )
    standby = [int(r["lag"]) for r in lag if kill < datetime.fromisoformat(r["time"]) < launch[1]]
    check(set(standby) == {SIZE - point}, "Лаг изменился во время остановки")
    return {
        "baseline": experiment(load(results / "baseline.csv"), longest),
        "experiment": experiment(test, longest),
        "reference_count": len(labels),
        "stream_matches": sum(r["work_format"] == labels.get(r["vacancy_id"]) for r in answers),
        "changed_by_filter": sum(
            line.split("raw= ")[1].split(" saved= ")[0] != line.split("saved= ")[1] for line in done
        ),
        "committed": len(done),
        "restart_offset": point,
        "repeated_read_id": int(ids[point]),
        "pause_seconds": round(pause, 3),
        "active_seconds": round(active, 3),
        "active_per_min": round(SIZE * 60 / active, 2),
        "total_seconds": round(elapsed, 3),
        "total_per_min": round(SIZE * 60 / elapsed, 2),
        "lag_samples": len(lag),
        "lag_during_pause": standby[0],
        "pause_samples": len(standby),
        "final_lag": int(lag[-1]["lag"]),
    }


if __name__ == "__main__":
    print(json.dumps(summarize(Path(sys.argv[1]) if len(sys.argv) > 1 else OUT), indent=2))
