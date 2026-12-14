"""Fetch one observation and wait for Kafka to acknowledge the write."""

import json
import logging

import requests
from kafka import KafkaProducer

from common import BROKER, TOPIC, configure_logging
from quality import CITY, InvalidWeather, validate

log = logging.getLogger("weather.producer")
API_URL = "https://api.open-meteo.com/v1/forecast"
FIELDS = {
    "temperature": "temperature_2m",
    "humidity": "relative_humidity_2m",
    "precipitation": "precipitation",
    "weather_code": "weather_code",
    "wind_speed": "wind_speed_10m",
}


def fetch_weather():
    response = requests.get(
        API_URL,
        params={
            "latitude": 11.0168, "longitude": 76.9558, "timezone": "GMT",
            "current": ",".join(FIELDS.values()),
        },
        timeout=(5, 15),
    )
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, dict) or data.get("utc_offset_seconds") != 0:
        raise InvalidWeather("expected a UTC response from Open-Meteo")
    current = data.get("current")
    if not isinstance(current, dict):
        raise InvalidWeather("missing current observations")
    event = {name: current.get(key) for name, key in FIELDS.items()}
    event.update(city=CITY, time=current.get("time"))
    validate(event, live=True)
    return event


def publish():
    configure_logging()
    event = fetch_weather()
    producer = KafkaProducer(
        bootstrap_servers=BROKER, acks="all", max_block_ms=15000,
    )
    try:
        payload = json.dumps(event, allow_nan=False).encode("utf-8")
        receipt = producer.send(TOPIC, value=payload).get(timeout=30)
        log.info("Published city=%s time=%sZ topic=%s partition=%d offset=%d",
                 CITY, event["time"], receipt.topic, receipt.partition, receipt.offset)
        return {"topic": receipt.topic, "partition": receipt.partition,
                "offset": receipt.offset, "event": event}
    finally:
        producer.close(timeout=5)


if __name__ == "__main__":
    publish()
