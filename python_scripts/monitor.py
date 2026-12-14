"""Check the actual MySQL row against the acknowledged Kafka publication."""

from contextlib import closing
from datetime import timezone
from decimal import Decimal, ROUND_HALF_UP
import logging

from common import configure_logging, connect
from quality import check_freshness, validate

log = logging.getLogger("weather.monitor")


def monitor(receipt, counts):
    configure_logging()
    key = (receipt["topic"], receipt["partition"], receipt["offset"])
    event = receipt["event"]
    expected_time = validate(event)
    with closing(connect()) as db, closing(db.cursor(dictionary=True)) as cursor:
        cursor.execute("""
            SELECT city, recorded_at, temperature, humidity, precipitation,
                   weather_code, wind_speed FROM weather_records
            WHERE kafka_topic=%s AND kafka_partition=%s AND kafka_offset=%s
        """, key)
        row = cursor.fetchone()
        if not row:
            raise RuntimeError(f"Missing published message {key}")
        cursor.execute("""
            SELECT COUNT(*) AS stored_24h FROM weather_records
            WHERE created_at >= UTC_TIMESTAMP() - INTERVAL 24 HOUR
              AND kafka_topic IS NOT NULL
        """)
        totals = cursor.fetchone()
        cursor.execute("""
            SELECT COUNT(*) AS rejected_24h FROM weather_rejections
            WHERE rejected_at >= UTC_TIMESTAMP() - INTERVAL 24 HOUR
        """)
        totals.update(cursor.fetchone())

    expected = {k: event[k] for k in ("city", "humidity", "weather_code")}
    expected["recorded_at"] = expected_time.replace(tzinfo=None)
    for field in ("temperature", "precipitation", "wind_speed"):
        expected[field] = Decimal(str(event[field])).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
    differences = [k for k in expected if row[k] != expected[k]]
    if differences:
        raise RuntimeError(f"Stored message {key} differs in {differences}")
    check_freshness(row["recorded_at"].replace(tzinfo=timezone.utc))
    summary = {**counts, **totals, "observed_utc": event["time"],
               "partition": key[1], "offset": key[2]}
    if totals["rejected_24h"]:
        log.warning("Review weather_rejections. Rejected in 24h=%s", totals["rejected_24h"])
    log.info("Delivery verified %s", summary)
    return summary
