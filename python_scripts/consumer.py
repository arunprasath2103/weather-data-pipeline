"""Persist each Kafka message, then commit its offset."""

import json
import logging
from contextlib import closing
from pathlib import Path
from time import monotonic

from kafka import KafkaConsumer

from common import BROKER, GROUP, TOPIC, configure_logging, connect
from quality import InvalidWeather, validate

log = logging.getLogger("weather.consumer")
SCHEMA = Path(__file__).with_name("schema.sql")
INSERT = """
    INSERT INTO weather_records (
        city, temperature, humidity, precipitation, weather_code, wind_speed,
        recorded_at, kafka_topic, kafka_partition, kafka_offset
    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    ON DUPLICATE KEY UPDATE id=id
"""
REJECT = """
    INSERT INTO weather_rejections (
        kafka_topic, kafka_partition, kafka_offset, reason, payload
    ) VALUES (%s,%s,%s,%s,%s)
    ON DUPLICATE KEY UPDATE id=id
"""


def initialise(cursor):
    for statement in SCHEMA.read_text(encoding="utf-8").split(";"):
        if statement.strip():
            cursor.execute(statement)
    # A legacy table without the unique index would silently duplicate replays.
    cursor.execute("""
        SELECT INDEX_NAME FROM information_schema.STATISTICS
        WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='weather_records'
          AND NON_UNIQUE=0 GROUP BY INDEX_NAME
        HAVING GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX)
            = 'kafka_topic,kafka_partition,kafka_offset'
    """)
    if not cursor.fetchall():
        raise RuntimeError("Missing Kafka message key. See docs/operations.md")


def persist(cursor, message):
    key = (message.topic, message.partition, message.offset)
    try:
        if message.value is None:
            raise InvalidWeather("null Kafka payload")
        event = json.loads(message.value.decode("utf-8"))
        when = validate(event)
    except (ValueError, RecursionError) as exc:
        reason = str(exc) if isinstance(exc, InvalidWeather) else "invalid JSON or UTF-8"
        cursor.execute(REJECT, (*key, reason, message.value))
        log.warning("Rejected topic=%s partition=%d offset=%d reason=%s", *key, reason)
        return "rejected" if cursor.rowcount else "duplicate"

    cursor.execute(INSERT, (
        event["city"], event["temperature"], event["humidity"],
        event["precipitation"], event["weather_code"], event["wind_speed"],
        when.replace(tzinfo=None), *key,
    ))
    return "inserted" if cursor.rowcount else "duplicate"


def consume(expected=None):
    configure_logging()
    started = monotonic()
    counts = {"inserted": 0, "duplicate": 0, "rejected": 0}
    with closing(connect()) as db, closing(db.cursor()) as cursor:
        initialise(cursor)
        consumer = KafkaConsumer(
            TOPIC, bootstrap_servers=BROKER, group_id=GROUP,
            auto_offset_reset="earliest", enable_auto_commit=False,
            max_poll_records=1, consumer_timeout_ms=10000,
        )
        try:
            for message in consumer:
                try:
                    outcome = persist(cursor, message)
                    db.commit()
                except Exception:
                    db.rollback()
                    raise
                # A crash here can replay a message. The unique key makes that safe.
                consumer.commit()
                counts[outcome] += 1
                log.info("Stored outcome=%s partition=%d offset=%d",
                         outcome, message.partition, message.offset)
                if (expected and message.partition == expected["partition"]
                        and message.offset >= expected["offset"]):
                    break
                if monotonic() - started > 100:
                    break
        finally:
            consumer.close()
            log.info("Batch counts=%s duration_seconds=%.2f", counts, monotonic()-started)

        if expected:
            # A previous attempt may already have stored and committed the target.
            cursor.execute("""
                SELECT 1 FROM weather_records WHERE kafka_topic=%s
                  AND kafka_partition=%s AND kafka_offset=%s
            """, (expected["topic"], expected["partition"], expected["offset"]))
            if not cursor.fetchone():
                raise RuntimeError("Published offset missing from MySQL. Check lag and rejections.")
    return counts


if __name__ == "__main__":
    consume()
