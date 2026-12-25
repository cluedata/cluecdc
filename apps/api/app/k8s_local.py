"""One-shot operations used by the local Kubernetes deployment."""

import argparse
import asyncio
import json
import subprocess
from urllib.request import urlopen

from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from app.cli import ensure_default_admin
from app.core.config import get_settings
from app.core.database import Session, engine
from app.models.entities import ConnectCluster, KafkaCluster
from app.repositories.metadata import audit
from app.schemas.requests import ConnectInput, KafkaInput

KAFKA = "Local Kafka"
CONNECT = "Local Kafka Connect"
REQUIRED_PLUGINS = {
    "io.debezium.connector.postgresql.PostgresConnector",
    "io.debezium.connector.mysql.MySqlConnector",
    "io.debezium.connector.jdbc.JdbcSinkConnector",
}


async def seed_infrastructure(db: AsyncSession, actor: str) -> None:
    # The operator may redeploy while a previous bootstrap Job is finishing.
    await db.execute(text("SELECT pg_advisory_xact_lock(731947230003)"))
    kafka = await db.scalar(
        select(KafkaCluster).where(KafkaCluster.bootstrap_servers == "kafka:9092").limit(1)
    )
    if kafka is None:
        data = KafkaInput(name=KAFKA, bootstrap_servers="kafka:9092")
        kafka = KafkaCluster(
            name=data.name,
            bootstrap_servers=data.bootstrap_servers,
            security_protocol=data.security_protocol,
            security_config_json=data.security_config({}),
        )
        db.add(kafka)
        await db.flush()
        audit(db, actor, "kafka_cluster.created", kafka)
    connect = await db.scalar(
        select(ConnectCluster.id)
        .where(ConnectCluster.base_url == "http://kafka-connect:8083")
        .limit(1)
    )
    if connect is None:
        config = ConnectInput(
            name=CONNECT, base_url="http://kafka-connect:8083", kafka_cluster_id=kafka.id
        )
        cluster = ConnectCluster(**config.model_dump())
        db.add(cluster)
        await db.flush()
        audit(db, actor, "connect_cluster.created", cluster)
    await db.commit()


async def bootstrap() -> None:
    settings = get_settings()
    if settings.environment != "development" or not settings.bootstrap_default_admin:
        raise RuntimeError("Local bootstrap requires development configuration")
    async with Session() as db:
        user, created = await ensure_default_admin(
            db, settings.default_admin_email, settings.default_admin_password.get_secret_value()
        )
        await seed_infrastructure(db, user.email)
    print("Local administrator created" if created else "Local administrator already exists")
    print("Local Kafka and Connect registrations are present")


async def database_probe(*, check_schema: bool) -> None:
    database = make_url(get_settings().database_url)
    try:
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(database.host, database.port or 5432), timeout=5
        )
        writer.close()
        await writer.wait_closed()
    except OSError:
        raise RuntimeError("PostgreSQL DNS or TCP connection failed") from None
    except TimeoutError:
        raise RuntimeError("PostgreSQL TCP connection timed out") from None
    print("PostgreSQL DNS and TCP connection succeeded")
    try:
        async with Session() as db:
            await asyncio.wait_for(db.execute(text("SELECT 1")), timeout=10)
            if check_schema:
                current = set(await db.scalars(text("SELECT version_num FROM alembic_version")))
                expected = set(ScriptDirectory.from_config(Config("alembic.ini")).get_heads())
                if current != expected:
                    raise RuntimeError("Metadata has pending Alembic revisions")
    except (OSError, TimeoutError):
        raise RuntimeError("PostgreSQL connection failed or timed out") from None
    print("PostgreSQL authenticated SELECT 1 succeeded")
    if check_schema:
        print("Metadata is at Alembic head")


def connect_probe() -> None:
    with urlopen("http://kafka-connect:8083/connector-plugins", timeout=10) as response:
        plugins = {item["class"] for item in json.load(response)}
    if missing := REQUIRED_PLUGINS - plugins:
        raise RuntimeError("Missing Kafka Connect plugins: " + ", ".join(sorted(missing)))
    print("Kafka Connect REST and required connector plugins are available")


async def run(command: str) -> None:
    try:
        if command == "bootstrap":
            await bootstrap()
        elif command == "migrate":
            await database_probe(check_schema=False)
            result = subprocess.run(["alembic", "upgrade", "head"], check=False)
            if result.returncode:
                raise RuntimeError("Alembic upgrade failed")
            await database_probe(check_schema=True)
        else:
            await database_probe(check_schema=True)
            connect_probe()
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["bootstrap", "migrate", "verify"])
    args = parser.parse_args()
    try:
        asyncio.run(run(args.command))
    except RuntimeError as error:
        print(f"Setup failed: {error}")
        return 1
    except Exception as error:
        # Driver errors can include endpoints or credential material.
        print(f"Setup failed ({type(error).__name__})")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
