"""Сравнение формата по всему описанию и по частям до запуска Kafka."""

import argparse
import csv
from time import perf_counter

from stream.data import RESULTS, batch, now, write_csv
from stream.model import MODEL, chunks, infer, merge


def measure(row, parts, baseline):
    start = perf_counter()
    answers = [infer(row["name"], text, baseline=baseline) for text in parts]
    seconds = round(perf_counter() - start, 4)
    return [a["work_format"] for a, _ in answers], seconds, max(t for _, t in answers)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline", action="store_true", help="Первый промпт, только вопрос о формате")
    baseline = parser.parse_args().baseline
    output = "baseline.csv" if baseline else "experiment.csv"
    rows = sorted(batch(), key=lambda r: (len(r["description"]), r["vacancy_id"]), reverse=True)[:20]
    with open("reference.csv", encoding="utf-8") as file:
        labels = {int(r["vacancy_id"]): r["work_format"] for r in csv.DictReader(file)}
    print(now(), "warmup", MODEL)
    infer("Инженер Go", "Возможна работа из дома.", baseline=baseline)
    stats = []
    for i, row in enumerate(rows):
        text = row["description"]
        v = row["vacancy_id"]
        # Чередование уменьшает зависимость сравнения от порядка запросов.
        order = ["whole", "parts"] if i % 2 == 0 else ["parts", "whole"]
        res = {
            key: measure(row, [text] if key == "whole" else list(chunks(text)), baseline) for key in order
        }
        (single,), t1, tokens = res["whole"]
        parts, t2, _ = res["parts"]
        combined = merge(parts)
        stats.append(
            dict(
                vacancy_id=v,
                chars=len(text),
                tokens=tokens,
                first=order[0],
                whole=single,
                whole_s=t1,
                n_parts=len(parts),
                votes="|".join(parts),
                merged=combined,
                parts_s=t2,
                changed=int(single != combined),
                reference=labels.get(v, ""),
            )
        )
        print(now(), i + 1, stats[-1])
        write_csv(RESULTS / output, stats)
    a = sum(r["whole_s"] for r in stats)
    b = sum(r["parts_s"] for r in stats)
    print(
        f"{now()} whole_s={a:.4f} parts_s={b:.4f} ratio={b / a:.4f} changed={sum(r['changed'] for r in stats)}"
    )
    if all(r["reference"] for r in stats):
        for key in ["whole", "merged"]:
            print(key, "matches", sum(r[key] == r["reference"] for r in stats), "/", len(stats))


if __name__ == "__main__":
    main()
