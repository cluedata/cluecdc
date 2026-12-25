import asyncio
import os

from alembic import context
from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import get_settings
from app.models import Base


def run(connection):
    context.configure(connection=connection, target_metadata=Base.metadata)
    with context.begin_transaction():
        if connection.dialect.name == "postgresql":
            # Serialize concurrent API startup migrations in this database.
            connection.execute(text("SELECT pg_advisory_xact_lock(731947230001)"))
        verify_key = (
            os.getenv("CLUECDC_COMPOSE_SECRETS_DIR")
            or os.getenv("CLUECDC_VERIFY_METADATA_KEY") == "true"
        )
        if verify_key and inspect(connection).has_table("secret_references"):
            ciphertext = connection.scalar(text("SELECT ciphertext FROM secret_references LIMIT 1"))
            if ciphertext is not None:
                key = get_settings().secret_encryption_key.get_secret_value().encode()
                try:
                    Fernet(key).decrypt(ciphertext.encode())
                except InvalidToken:
                    raise RuntimeError(
                        "SECRET_ENCRYPTION_KEY cannot decrypt existing metadata. "
                        "Restore the original key from the deployment's credential backup."
                    ) from None
        context.run_migrations()


async def main():
    engine = create_async_engine(get_settings().database_url)
    async with engine.connect() as conn:
        await conn.run_sync(run)
    await engine.dispose()


if context.is_offline_mode():
    context.configure(
        url=get_settings().database_url, target_metadata=Base.metadata, literal_binds=True
    )
    with context.begin_transaction():
        context.run_migrations()
else:
    asyncio.run(main())
