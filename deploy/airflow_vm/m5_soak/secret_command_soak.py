#!/usr/bin/env python3
"""Read M5 soak Airflow secrets from Compose tmpfs secret mounts."""

from __future__ import annotations

import hashlib
import hmac
import sys
from pathlib import Path
from urllib.parse import quote

SECRET_ROOT = Path("/run/secrets")
SECRET_FILENAMES = {
    "fernet-key": "fernet_key",
    "metadata-db-password": "metadata_db_password",
    "source-db-password": "source_db_password",
}
API_SECRET_CONTEXT = b"dataforge-m5-airflow-api-secret-v1"
JWT_SECRET_CONTEXT = b"dataforge-m5-airflow-jwt-secret-v1"


def _read_secret(name: str) -> str:
    filename = SECRET_FILENAMES.get(name)
    if filename is None:
        raise RuntimeError("Unsupported M5 secret name")
    path = SECRET_ROOT / filename
    try:
        value = path.read_text(encoding="utf-8")
    except OSError:
        raise RuntimeError("Required tmpfs secret is unavailable") from None
    if not value or any(ord(character) < 32 for character in value):
        raise RuntimeError("Required tmpfs secret is invalid")
    return value


def _derive_secret(fernet_key: str, context: bytes) -> str:
    return hmac.new(fernet_key.encode("ascii"), context, hashlib.sha256).hexdigest()


def main() -> int:
    if len(sys.argv) != 2:
        return 2
    action = sys.argv[1]
    if action == "fernet-key":
        value = _read_secret("fernet-key")
    elif action == "database-url":
        password = quote(_read_secret("metadata-db-password"), safe="")
        value = f"postgresql+psycopg2://airflow:{password}@postgres:5432/airflow"
    elif action == "source-database-url":
        password = quote(_read_secret("source-db-password"), safe="")
        value = f"postgresql+psycopg2://commerce_app:{password}@postgres:5432/commerce_source"
    elif action == "api-secret":
        value = _derive_secret(_read_secret("fernet-key"), API_SECRET_CONTEXT)
    elif action == "jwt-secret":
        value = _derive_secret(_read_secret("fernet-key"), JWT_SECRET_CONTEXT)
    else:
        return 2
    sys.stdout.write(value)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
