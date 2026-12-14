"""Runtime configuration shared by the weather tasks."""

import logging
import os
from pathlib import Path

TOPIC = "weather-data"
BROKER = "kafka:9092"
GROUP = "weather-mysql-consumer"
PASSWORD_FILE = Path(__file__).resolve().parents[1] / "config" / "weather_mysql_password"


def connect():
    import mysql.connector

    password = os.environ.get("WEATHER_MYSQL_PASSWORD")
    if not password and PASSWORD_FILE.is_file():
        password = PASSWORD_FILE.read_text(encoding="utf-8").strip()
    if not password:
        raise RuntimeError("Missing MySQL password. See README setup instructions.")
    return mysql.connector.connect(
        host="mysql", user=os.getenv("WEATHER_MYSQL_USER", "root"),
        password=password, database="weather_db", connection_timeout=10,
        read_timeout=20, write_timeout=20, time_zone="+00:00",
    )


def configure_logging():
    # Airflow already supplies handlers. Standalone scripts need their own.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    logging.getLogger("kafka").setLevel(logging.WARNING)
