"""Полный опыт. Модель получает сообщения только из Kafka."""

import csv
import re
import subprocess as sp
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from confluent_kafka import TopicPartition

from stream.broker import DECISION, consumer, setup
from stream.data import LOGS, RESULTS, SIZE, TARGET, batch, catalog, now
from stream.sink import create_table

STOP_AFTER = 75
PAUSE = 120


def service(name):
    return [sys.executable, "-u", "-m", "stream." + name]


def group_snapshot(stage):
    with (LOGS / "groups.log").open("a") as out:
        print(now(), stage, flush=True, file=out)
        sp.run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "kafka",
                "kafka-consumer-groups",
                "--bootstrap-server",
                "localhost:29092",
                "--group",
                DECISION,
                "--describe",
            ],
            check=True,
            stdout=out,
            stderr=sp.STDOUT,
            timeout=45,
        )


def monitor(stop, ready):
    # Этот клиент только запрашивает offset группы, не подписывается на топик.
    reader = consumer(DECISION)
    partition = TopicPartition("vacancies", 0)
    table = catalog().load_table(TARGET)
    try:
        with (RESULTS / "lag.csv").open("w") as out:
            writer = csv.writer(out, lineterminator="\n")
            writer.writerow(["time", "end_offset", "committed", "lag", "iceberg_rows", "remaining"])
            while True:
                last = stop.is_set()
                _, end = reader.get_watermark_offsets(partition, timeout=10)
                committed = reader.committed([partition], timeout=10)[0]
                if committed.error:
                    raise RuntimeError(committed.error)
                pos = max(0, committed.offset)
                rows = table.refresh().scan().count()
                writer.writerow([now(), end, pos, end - pos, rows, end - rows])
                out.flush()
                ready.set()
                if last:
                    break
                stop.wait(5)
    finally:
        reader.close()


def run_decision(first, pool, snapshots):
    with (LOGS / "decision.log").open("a") as file:
        proc = sp.Popen(service("decision"), stdout=sp.PIPE, stderr=sp.STDOUT, text=True)
        print(now(), "launch", proc.pid, flush=True)
        try:
            for line in proc.stdout:
                print(line, end="", file=file, flush=True)
                if " committed=30 " in line or " committed=105 " in line:
                    snapshots.append(pool.submit(group_snapshot, "processing"))
                if first and f" read offset={STOP_AFTER} " in line:
                    # Запрос начат, но транзакция для этой вакансии ещё не зафиксирована.
                    time.sleep(0.1)
                    proc.kill()
                    code = proc.wait(timeout=10)
                    print(now(), "SIGKILL", proc.pid, "returncode", code, flush=True)
                    if code != -9:
                        raise RuntimeError("Не удалось прервать процесс")
                    return
            if proc.wait() != 0 or first:
                raise RuntimeError("Сервис завершился раньше времени, см. decision.log")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


def main():
    if not re.fullmatch(r"streaming\.[A-Za-z][A-Za-z0-9_]*", TARGET):
        raise ValueError("Недопустимое имя HW7_NAME")
    rows = batch()
    longest = sorted(rows, key=lambda r: (len(r["description"]), r["vacancy_id"]), reverse=True)[:20]
    with (RESULTS / "experiment.csv").open(encoding="utf-8") as file:
        tested = [int(row["vacancy_id"]) for row in csv.DictReader(file)]
    if len(rows) != SIZE or tested != [r["vacancy_id"] for r in longest]:
        raise RuntimeError("Нужны полная выборка и эксперимент на 20 самых длинных описаниях")
    setup()
    create_table()
    with (LOGS / "producer.log").open("w") as file:
        sp.run(service("producer"), stdout=file, stderr=sp.STDOUT, check=True)
    print(now(), "sent", SIZE, flush=True)
    stop, ready = Event(), Event()
    snapshots = []
    with ThreadPoolExecutor(max_workers=2) as pool, (LOGS / "sink.log").open("w") as file:
        sink = sp.Popen(service("sink"), stdout=file, stderr=sp.STDOUT)
        watch = pool.submit(monitor, stop, ready)
        try:
            if not ready.wait(30):
                watch.result(timeout=1)
                raise RuntimeError("Нет первого замера")
            run_decision(True, pool, snapshots)
            time.sleep(20)  # Ждём истечения таймаута сессии участника (15 с).
            snapshots.append(pool.submit(group_snapshot, "paused"))
            time.sleep(PAUSE - 20)
            print(now(), "restart", DECISION, flush=True)
            run_decision(False, pool, snapshots)
            if sink.wait(timeout=90):
                raise RuntimeError("Ошибка Iceberg, см. sink.log")
            print(now(), "done", flush=True)
        finally:
            stop.set()
            if sink.poll() is None:
                sink.terminate()
                sink.wait(timeout=15)
            watch.result()
        for snapshot in snapshots:
            snapshot.result()
    group_snapshot("finished")


if __name__ == "__main__":
    main()
