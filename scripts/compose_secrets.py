"""Initialize missing Compose credentials inside the Linux secrets container."""

import base64
import os
import secrets
from pathlib import Path
from tempfile import NamedTemporaryFile

APP_GROUP = 42001
CONNECT_GROUP = 42002
DEMO_GROUP = 42003
CORE = {
    "POSTGRES_PASSWORD": APP_GROUP,
    "SECRET_ENCRYPTION_KEY": APP_GROUP,
    "SESSION_SECRET": APP_GROUP,
    "CONNECT_SECRET_TOKEN": CONNECT_GROUP,
}
DEMO = {
    "postgres-demo": (
        "DEMO_POSTGRES_PASSWORD",
        "POSTGRES_DEMO_SOURCE_PASSWORD",
        "POSTGRES_DEMO_DESTINATION_PASSWORD",
    ),
    "mysql-demo": (
        "MYSQL_ROOT_PASSWORD",
        "MYSQL_DEMO_SOURCE_PASSWORD",
        "MYSQL_DEMO_DESTINATION_PASSWORD",
    ),
    "minio": ("MINIO_ROOT_PASSWORD",),
    "clickhouse": ("CLICKHOUSE_PASSWORD",),
}
OVERRIDE_NAMES = {
    "POSTGRES_PASSWORD": "METADATA_PASSWORD or CLUECDC_LOCAL_PASSWORD",
    "DEMO_POSTGRES_PASSWORD": "POSTGRES_DEMO_ADMIN_PASSWORD",
    "MYSQL_ROOT_PASSWORD": "MYSQL_DEMO_ADMIN_PASSWORD",
    "MINIO_ROOT_PASSWORD": "MINIO_SECRET_KEY",
    "CLICKHOUSE_PASSWORD": "CLICKHOUSE_TEST_PASSWORD",
}


class InitializationError(Exception):
    pass


def validate(name: str, value: str) -> None:
    if not value or "\n" in value or "\r" in value or "\0" in value:
        raise InitializationError(f"{name} must be a nonempty single-line credential.")
    if name == "SECRET_ENCRYPTION_KEY":
        try:
            if len(base64.urlsafe_b64decode(value.encode())) == 32:
                return
        except ValueError:
            pass
        raise InitializationError("SECRET_ENCRYPTION_KEY must be a valid Fernet key.")
    if name == "CONNECT_SECRET_TOKEN" and len(value) < 32:
        raise InitializationError(
            "CONNECT_SECRET_TOKEN must be at least 32 characters."
        )


def generate(name: str) -> str:
    if name == "SECRET_ENCRYPTION_KEY":
        return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
    return secrets.token_hex(32)


def plan(
    directory: Path, data: Path, env: dict[str, str]
) -> dict[str, tuple[str, int]]:
    if env.get("ENVIRONMENT") == "production" and any(
        not env.get(name) for name in CORE
    ):
        raise InitializationError(
            "Production requires explicit METADATA_PASSWORD (or CLUECDC_LOCAL_PASSWORD), "
            "SECRET_ENCRYPTION_KEY, SESSION_SECRET and CONNECT_SECRET_TOKEN."
        )
    if not (data / "metadata").is_dir():
        raise InitializationError(
            "The metadata volume must be mounted for credential initialization."
        )
    scopes = {"metadata": CORE}
    scopes.update(
        {scope: dict.fromkeys(names, DEMO_GROUP) for scope, names in DEMO.items()}
    )
    pending = {}
    for scope, required in scopes.items():
        data_path = data / scope
        if not data_path.is_dir():
            continue  # The demo extension supplies additional data mounts.
        existing = any(data_path.iterdir())
        for name, group in required.items():
            configured = env.get(name)
            setting = OVERRIDE_NAMES.get(name, name)
            path = directory / name
            if path.is_file():
                stored = path.read_text(encoding="utf-8")
                validate(name, stored)
                if configured and configured != stored:
                    raise InitializationError(
                        f"{setting} conflicts with the stored Compose credential. "
                        "Restore the previous override or remove the override to reuse the stored value."
                    )
            elif configured:
                validate(name, configured)
            elif existing:
                raise InitializationError(
                    f"Existing {scope} data requires {setting}. Restore the original configuration "
                    "or the matching compose-secrets volume from backup before starting."
                )
            else:
                pending[name] = (generate(name), group)
    return pending


def initialize(directory: Path, data: Path, env: dict[str, str]) -> None:
    import fcntl  # The initializer runs in a Linux container on every host.

    os.chmod(directory, 0o711)
    with (directory / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for name, (value, group) in plan(directory, data, env).items():
            with NamedTemporaryFile(dir=directory, delete=False) as output:
                output.write(value.encode())
                output.flush()
                os.fchown(output.fileno(), 0, group)
                os.fchmod(output.fileno(), 0o440)
                os.fsync(output.fileno())
            os.replace(output.name, directory / name)
        # Connect and the app share the token, but only the app can read session,
        # encryption and metadata credentials. The app joins both groups.
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


if __name__ == "__main__":
    os.umask(0o077)
    try:
        initialize(Path("/run/cluecdc-secrets"), Path("/data"), dict(os.environ))
    except InitializationError as error:
        raise SystemExit(f"Compose secrets: {error}") from None
    except (OSError, UnicodeError):
        raise SystemExit(
            "Compose secrets: unable to read or write secret storage or inspect data volumes. "
            "Check volume access and restore the original secrets from backup if needed."
        ) from None
