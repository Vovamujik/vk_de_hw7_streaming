"""Одна вакансия — одна отправка. Следующая уходит после подтверждения."""

from confluent_kafka import Producer

from stream.broker import CONFIG, encode
from stream.data import batch, now


def main():
    producer = Producer({**CONFIG, "enable.idempotence": True, "message.timeout.ms": 30000})
    for row in batch():
        event = {k: row[k] for k in ("vacancy_id", "name", "description")}
        event["sent_at"] = now()
        key = str(event["vacancy_id"])
        ack = []
        producer.produce(
            "vacancies",
            key=key,
            value=encode("vacancies", event),
            on_delivery=lambda err, msg: ack.append((err, msg.offset())),
        )
        if producer.flush(35) or not ack or ack[0][0]:
            raise RuntimeError(f"Не доставлено {key}: {ack}")
        print(now(), f"vacancy_id={key} offset={ack[0][1]}")


if __name__ == "__main__":
    main()
