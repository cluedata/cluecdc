"""Validate or construct a local Kubernetes Secret inside the API image."""

import argparse
import base64
import binascii
import json
import os
import re
import secrets
import sys

from cryptography.fernet import Fernet
from sqlalchemy.engine import URL, make_url

CORE = {
    "metadata-password": "METADATA_PASSWORD",
    "database-url": "DATABASE_URL",
    "secret-encryption-key": "SECRET_ENCRYPTION_KEY",
    "connect-secret-token": "CONNECT_SECRET_TOKEN",
    "session-secret": "SESSION_SECRET",
    "kafka-cluster-id": None,
}
ADMIN = {"email": "DEFAULT_ADMIN_EMAIL", "password": "DEFAULT_ADMIN_PASSWORD"}
FIXED_PASSWORD = "cluecdc-admin"


class SecretError(Exception):
    pass


def read_values(document: dict, keys: dict[str, str | None]) -> dict[str, str]:
    supplied = document.get("data", {})
    values = {}
    for key in keys:
        try:
            values[key] = base64.b64decode(supplied[key], validate=True).decode()
        except (KeyError, TypeError, UnicodeError, binascii.Error):
            raise SecretError(
                f"Existing Secret is missing a valid {key} key. Restore it."
            ) from None
    return values


def database_address(value: str, namespace: str) -> URL:
    try:
        url = make_url(value)
        local_names = {
            "cluecdc-metadata",
            f"cluecdc-metadata.{namespace}",
            f"cluecdc-metadata.{namespace}.svc",
            f"cluecdc-metadata.{namespace}.svc.cluster.local",
        }
        if (
            url.drivername == "postgresql+asyncpg"
            and url.host in local_names
            and url.port in (None, 5432)
            and url.username == url.database == "cluecdc"
            and url.password
            and not url.query
        ):
            return url
    except Exception:
        pass
    raise SecretError(
        "DATABASE_URL must target the local cluecdc PostgreSQL database."
    ) from None


def core_values(env: dict[str, str], namespace: str) -> dict[str, str]:
    address = env.get("DATABASE_URL")
    password = env.get("METADATA_PASSWORD") or (
        database_address(address, namespace).password
        if address
        else secrets.token_hex(32)
    )
    return {
        "metadata-password": str(password),
        "database-url": address
        or URL.create(
            "postgresql+asyncpg",
            "cluecdc",
            password,
            "cluecdc-metadata",
            5432,
            "cluecdc",
        ).render_as_string(hide_password=False),
        "secret-encryption-key": env.get("SECRET_ENCRYPTION_KEY")
        or Fernet.generate_key().decode(),
        "session-secret": env.get("SESSION_SECRET") or secrets.token_urlsafe(32),
        "connect-secret-token": env.get("CONNECT_SECRET_TOKEN")
        or secrets.token_urlsafe(32),
        "kafka-cluster-id": secrets.token_urlsafe(16),
    }


def admin_values(env: dict[str, str]) -> dict[str, str]:
    fixed = env.get("CLUECDC_FIXED_ADMIN_PASSWORD") == "1"
    password = env.get("DEFAULT_ADMIN_PASSWORD") or (
        FIXED_PASSWORD if fixed else secrets.token_urlsafe(24)
    )
    if password == FIXED_PASSWORD and not fixed:
        raise SecretError(
            "Using the development fixed password requires CLUECDC_FIXED_ADMIN_PASSWORD=1."
        )
    return {
        "email": (env.get("DEFAULT_ADMIN_EMAIL") or "admin@cluecdc.local")
        .strip()
        .casefold(),
        "password": password,
    }


def validate_values(name: str, values: dict[str, str], namespace: str) -> None:
    for key, value in values.items():
        if not value or any(char in value for char in "\r\n\x00"):
            raise SecretError(f"{name} requires a nonempty single-line {key}.")
    if name == "cluecdc-local-admin":
        parts = values["email"].split("@")
        if (
            len(values["email"]) > 320
            or len(parts) != 2
            or not parts[0]
            or "." not in parts[1]
            or any(char.isspace() for char in values["email"])
        ):
            raise SecretError("DEFAULT_ADMIN_EMAIL must be a valid email address.")
        if not 8 <= len(values["password"]) <= 1024:
            raise SecretError("DEFAULT_ADMIN_PASSWORD must be 8–1024 characters.")
        return

    if (
        database_address(values["database-url"], namespace).password
        != values["metadata-password"]
    ):
        raise SecretError(
            "database-url and metadata-password disagree. Restore the original credentials."
        )
    try:
        Fernet(values["secret-encryption-key"].encode())
    except ValueError:
        raise SecretError("secret-encryption-key must be a valid Fernet key.") from None
    for key in ("session-secret", "connect-secret-token"):
        if len(values[key]) < 32 or len(set(values[key])) < 8:
            raise SecretError(
                f"{key} requires a strong credential of at least 32 characters."
            )
    if not re.fullmatch(r"[!-~]+", values["connect-secret-token"]):
        raise SecretError(
            "connect-secret-token must be printable ASCII without whitespace."
        )
    if (
        len(
            {
                values[key]
                for key in (
                    "session-secret",
                    "connect-secret-token",
                    "secret-encryption-key",
                )
            }
        )
        != 3
    ):
        raise SecretError(
            "The session, Connect and encryption credentials must be distinct."
        )
    if not re.fullmatch(r"[\w-]{22}", values["kafka-cluster-id"], flags=re.ASCII):
        raise SecretError("The persisted Kafka cluster ID is invalid.")


def ensure_values(name, namespace, env, existing=None):
    keys = ADMIN if name == "cluecdc-local-admin" else CORE
    if existing is None:
        values = admin_values(env) if keys is ADMIN else core_values(env, namespace)
    else:
        values = read_values(existing, keys)
        for key, setting in keys.items():
            override = env.get(setting) if setting else None
            if key == "email" and override:
                override = override.strip().casefold()
            if override and override != values[key]:
                raise SecretError(
                    f"{setting} conflicts with the existing Secret. Keep the original value."
                )
        if keys is ADMIN and env.get("CLUECDC_FIXED_ADMIN_PASSWORD") == "1":
            if (
                not env.get("DEFAULT_ADMIN_PASSWORD")
                and values["password"] != FIXED_PASSWORD
            ):
                raise SecretError(
                    "Fixed password conflicts with the existing administrator Secret."
                )
    validate_values(name, values, namespace)
    return values


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["create", "validate"])
    parser.add_argument("namespace")
    parser.add_argument("name", choices=["cluecdc-secrets", "cluecdc-local-admin"])
    args = parser.parse_args()
    try:
        existing = json.load(sys.stdin) if args.action == "validate" else None
        values = ensure_values(args.name, args.namespace, dict(os.environ), existing)
        if args.action == "create":
            json.dump(
                {
                    "apiVersion": "v1",
                    "kind": "Secret",
                    "metadata": {
                        "name": args.name,
                        "namespace": args.namespace,
                        "labels": {"cluecdc.io/managed-by": "k8s-local"},
                    },
                    "type": "Opaque",
                    "immutable": True,
                    "data": {
                        key: base64.b64encode(value.encode()).decode()
                        for key, value in values.items()
                    },
                },
                sys.stdout,
            )
    except SecretError as error:
        print(f"{args.name}: {error}", file=sys.stderr)
        return 1
    except (ValueError, AttributeError, TypeError):
        print(f"{args.name}: invalid credential input.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
