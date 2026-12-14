"""Rules shared by Open-Meteo ingestion and Kafka consumption."""

from datetime import datetime, timedelta, timezone
import math

CITY = "Coimbatore"
WEATHER_CODES = {
    0, 1, 2, 3, 45, 48, 51, 53, 55, 56, 57, 61, 63, 65, 66, 67,
    71, 73, 75, 77, 80, 81, 82, 85, 86, 95, 96, 99,
}
MAX_AGE = timedelta(hours=2)


class InvalidWeather(ValueError):
    """A permanent data error, distinct from a service outage."""


def check_freshness(when):
    age = datetime.now(timezone.utc) - when
    if age < -timedelta(minutes=5):
        raise InvalidWeather("observation is more than five minutes in the future")
    if age > MAX_AGE:
        raise InvalidWeather("observation is more than two hours old")


def validate(event, *, live=False):
    """Return a UTC datetime. Older Kafka events may be legitimate replays."""
    if not isinstance(event, dict) or event.get("city") != CITY:
        raise InvalidWeather("expected an object with city Coimbatore")

    for field, low, high in (
        ("temperature", -90, 60),
        ("humidity", 0, 100),
        ("precipitation", 0, 9999.99),
        ("wind_speed", 0, 500),
    ):
        value = event.get(field)
        if (type(value) not in (int, float) or not low <= value <= high
                or not math.isfinite(value)):
            raise InvalidWeather(f"{field} must be a number in [{low}, {high}]")
    if type(event["humidity"]) is not int:
        raise InvalidWeather("humidity must be an integer")
    code = event.get("weather_code")
    if type(code) is not int or code not in WEATHER_CODES:
        raise InvalidWeather("missing or unsupported weather_code")

    stamp = event.get("time")
    if not isinstance(stamp, str) or len(stamp) != 16:
        raise InvalidWeather("expected UTC time YYYY-MM-DDTHH:MM")
    try:
        when = datetime.strptime(stamp, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise InvalidWeather("invalid observation time") from exc
    if when.year < 1000 or when > datetime.now(timezone.utc) + timedelta(minutes=5):
        raise InvalidWeather("observation time outside supported range")
    if live:
        check_freshness(when)
    return when
