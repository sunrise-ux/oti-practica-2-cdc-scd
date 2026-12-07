"""Учебный CDC-consumer: Kafka -> транзакционная SCD Type 2 в PostgreSQL.

"""
import json
import logging
import os
import time

from confluent_kafka import Consumer, KafkaException
import psycopg
from psycopg.rows import dict_row

from logic import unwrap, event_timestamp, after_or_before, monotonic_start, same_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("scd2")
INFINITY = "9999-01-01 00:00:00+00"
MAX_ATTEMPTS = 8
RETRY_DELAY = 3


def apply_message(conn, msg):
    if msg.value() is None:  # возможный Kafka tombstone, бизнес-операция уже пришла отдельно
        return "tombstone"
    event = unwrap(json.loads(msg.value().decode("utf-8")))
    op, row = after_or_before(event)
    ts = event_timestamp(event)
    account_id = int(row["account_id"])

    # Запись об обработанном Kafka-offset и изменение SCD идут ОДНОЙ транзакцией.
    with conn.transaction():
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """INSERT INTO processed_events(topic, partition_id, offset_id, event_op, source_event_at)
                   VALUES (%s, %s, %s, %s, %s)
                   ON CONFLICT DO NOTHING RETURNING offset_id""",
                (msg.topic(), msg.partition(), msg.offset(), op, ts),
            )
            if cur.fetchone() is None:
                return "duplicate"
            cur.execute(
                """SELECT version_id, owner_name, status, valid_from
                   FROM account_history
                   WHERE account_id = %s AND is_current = TRUE FOR UPDATE""",
                (account_id,),
            )
            current = cur.fetchone()

            if op == "d":
                if current is not None:
                    effective_ts = monotonic_start(ts, current["valid_from"])
                    cur.execute(
                        """UPDATE account_history
                           SET valid_to=%s, is_current=FALSE, closed_by_op='d'
                           WHERE version_id=%s""",
                        (effective_ts, current["version_id"]),
                    )
                return "delete"

            if current is not None and same_values(row, current):
                # Если обновилось только updated_at, не создаём лишнюю историческую версию.
                return "no_business_change"

            effective_ts = monotonic_start(ts, current["valid_from"] if current else None)
            if current is not None:
                cur.execute(
                    """UPDATE account_history
                       SET valid_to=%s, is_current=FALSE, closed_by_op=%s
                       WHERE version_id=%s""",
                    (effective_ts, op, current["version_id"]),
                )
            cur.execute(
                """INSERT INTO account_history
                       (account_id,owner_name,status,valid_from,valid_to,is_current,opened_by_op)
                       VALUES (%s,%s,%s,%s,%s,TRUE,%s)""",
                (account_id, row["owner_name"], row["status"], effective_ts, INFINITY, op),
            )
    return "new_version"


def process_message(consumer, msg):
    """Не читаем следующее сообщение до записи и подтверждения текущего."""
    event_id = f"{msg.topic()}:{msg.partition()}:{msg.offset()}"
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            # Новое подключение на каждой попытке: старое могло оборваться.
            with psycopg.connect(
                os.environ["HISTORY_DSN"],
                autocommit=True,
                connect_timeout=5,
                options="-c statement_timeout=10000 -c lock_timeout=5000",
            ) as conn:
                result = apply_message(conn, msg)
        except psycopg.Error as exc:
            LOG.warning(
                "DB_ERROR event %s attempt=%s/%s; offset NOT committed: %s",
                event_id, attempt, MAX_ATTEMPTS, exc,
            )
            if attempt == MAX_ATTEMPTS:
                # Не пропускаем запись даже при длительном или постоянном сбое.
                # Контейнер перезапустится и Kafka выдаст неподтверждённое событие.
                LOG.error("RETRY_EXHAUSTED event %s; stopping consumer", event_id)
                raise
            time.sleep(RETRY_DELAY)
            continue

        # До этой строки дошли только после завершения транзакции PostgreSQL.
        # При сбое commit завершаем процесс, не читая следующее сообщение.
        # Если запись уже была в БД, processed_events защитит при повторной доставке.
        try:
            committed = consumer.commit(message=msg, asynchronous=False)
            if not committed or any(part.error is not None for part in committed):
                raise RuntimeError(f"Kafka commit failed: {committed}")
            if not any(
                part.topic == msg.topic()
                and part.partition == msg.partition()
                and part.offset == msg.offset() + 1
                for part in committed
            ):
                raise RuntimeError(f"Unexpected committed offset: {committed}")
        except Exception:
            LOG.exception("COMMIT_ERROR event %s; stopping consumer", event_id)
            raise
        LOG.info(
            "event %s -> %s; COMMITTED next_offset=%s attempt=%s",
            event_id, result, msg.offset() + 1, attempt,
        )
        return result


def main():
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "group.id": "oti-p2-scd2-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "max.poll.interval.ms": 300000,
    })
    consumer.subscribe([os.environ["KAFKA_TOPIC"]])
    LOG.info("Ожидание CDC: topic=%s", os.environ["KAFKA_TOPIC"])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().fatal():
                    raise KafkaException(msg.error())
                LOG.warning("Kafka: %s", msg.error())
                continue
            # Ошибки, не обработанные внутри process_message, завершают процесс.
            # Нельзя проглотить исключение и подтвердить более поздний offset.
            process_message(consumer, msg)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
