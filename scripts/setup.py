"""Create local-only credentials for a new checkout. Existing files are preserved."""

import base64
import os
from pathlib import Path
import secrets

ROOT = Path(__file__).resolve().parents[1]


def setup():
    for folder in ("config", "logs", "plugins"):
        (ROOT / folder).mkdir(exist_ok=True)
    env = ROOT / ".env"
    password = ROOT / "config" / "weather_mysql_password"
    if env.exists() or password.exists():
        if env.is_file() and password.is_file():
            print("Using existing local settings.")
            return
        raise SystemExit("Incomplete local settings. Restore the missing file. See docs/operations.md.")
    if hasattr(os, "umask"):
        os.umask(0o077)
    uid = os.getuid() if hasattr(os, "getuid") and os.getuid() else 50000
    settings = {
        "AIRFLOW_UID": uid,
        "FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
        "AIRFLOW__API_AUTH__JWT_SECRET": secrets.token_hex(32),
        "POSTGRES_PASSWORD": secrets.token_hex(24),
        "_AIRFLOW_WWW_USER_USERNAME": "airflow",
        "_AIRFLOW_WWW_USER_PASSWORD": secrets.token_urlsafe(20),
    }
    with env.open("x", encoding="utf-8") as f:
        for key, value in settings.items():
            f.write(f"{key}={value}\n")
    with password.open("x", encoding="utf-8") as f:
        f.write(secrets.token_hex(24))
    print("Local settings created. Find the Airflow login in .env.")


if __name__ == "__main__":
    setup()
