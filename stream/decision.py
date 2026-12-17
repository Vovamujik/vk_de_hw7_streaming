"""Один вызов Ollama на два вопроса. Ответ и входной offset — одна транзакция Kafka."""

from time import perf_counter

from confluent_kafka import Producer, TopicPartition

from stream.broker import CONFIG, DECISION, consumer, decode, encode
from stream.data import SIZE, now
from stream.model import MODEL, infer, supported_format


def main():
    producer = Producer({**CONFIG, "transactional.id": "go-classifier-v1"})
    producer.init_transactions(60)
    source = consumer(DECISION)
    source.subscribe(["vacancies"])
    print(now(), "start", DECISION, MODEL)
    try:
        while True:
            msg = source.poll(1)
            if msg is None:
                continue
            row = decode(msg)
            key = row["vacancy_id"]
            offset = msg.offset()
            print(now(), f"read offset={offset} vacancy_id={key}", flush=True)
            start = perf_counter()
            result, tokens = infer(row["name"], row["description"])
            answer = dict(
                vacancy_id=key,
                grade=result["grade"],
                work_format=supported_format(row["name"], row["description"], result["work_format"]),
                model=MODEL,
                answered_at=now(),
            )
            value = encode("answers", answer)
            producer.begin_transaction()
            producer.produce("answers", key=msg.key(), value=value)
            producer.send_offsets_to_transaction(
                [TopicPartition("vacancies", 0, offset + 1)], source.consumer_group_metadata(), 30
            )
            producer.commit_transaction(30)
            print(
                now(),
                f"committed={offset + 1} vacancy_id={key} tokens={tokens} seconds={perf_counter() - start:.4f}",
                result["grade"],
                "raw=",
                result["work_format"],
                "saved=",
                answer["work_format"],
                flush=True,
            )
            if offset + 1 == SIZE:
                break
    finally:
        source.close()


if __name__ == "__main__":
    main()
