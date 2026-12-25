import argparse
import asyncio
import getpass
from collections.abc import Sequence

from argon2 import PasswordHasher
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.auth import PASSWORD_MIN_LENGTH, normalize_email
from app.core.config import get_settings
from app.core.database import Session, engine
from app.models.entities import AuthSession, User
from app.repositories.metadata import audit_event


def admin_password_hash(password: str) -> str:
    if not PASSWORD_MIN_LENGTH <= len(password) <= 1024:
        raise ValueError(f"Password must be {PASSWORD_MIN_LENGTH}–1024 characters")
    return PasswordHasher().hash(password)


async def create_admin(db: AsyncSession, email: str, password: str) -> User:
    normalized = normalize_email(email)
    if await db.scalar(select(User).where(User.email == normalized)):
        raise ValueError("A user with this email already exists")
    user = User(
        email=normalized,
        password_hash=admin_password_hash(password),
        role="ADMIN",
        status="ACTIVE",
    )
    db.add(user)
    await db.flush()
    audit_event(db, normalized, "USER_ACTIVATED", "users", str(user.id), {"bootstrap": True})
    await db.commit()
    return user


async def ensure_default_admin(db: AsyncSession, email: str, password: str) -> tuple[User, bool]:
    normalized = normalize_email(email)
    if db.get_bind().dialect.name == "postgresql":
        await db.execute(text("SELECT pg_advisory_xact_lock(731947230002)"))
    existing = await db.scalar(select(User).where(User.email == normalized))
    if existing:
        if existing.role != "ADMIN" or existing.status != "ACTIVE":
            raise ValueError(
                "The configured default Admin email belongs to a non-active Admin account"
            )
        return existing, False
    return await create_admin(db, normalized, password), True


async def reset_admin_password(db: AsyncSession, email: str, password: str) -> None:
    normalized = normalize_email(email)
    user = await db.scalar(select(User).where(User.email == normalized).with_for_update())
    if user is None or user.role != "ADMIN" or user.status != "ACTIVE":
        raise ValueError("Password reset requires an existing active Admin account")
    user.password_hash = admin_password_hash(password)
    await db.execute(delete(AuthSession).where(AuthSession.user_id == user.id))
    audit_event(db, normalized, "ADMIN_PASSWORD_RESET", "users", str(user.id))
    await db.commit()


async def _run_admin_password_command(email: str | None, *, reset: bool) -> int:
    selected_email = email or input("Email: ").strip()
    password = getpass.getpass("Password: ")
    confirmation = getpass.getpass("Confirm password: ")
    if password != confirmation:
        raise ValueError("Passwords do not match")
    try:
        async with Session() as db:
            if reset:
                await reset_admin_password(db, selected_email, password)
                print("Admin password updated and existing sessions revoked")
            else:
                user = await create_admin(db, selected_email, password)
                print(f"Admin created: {user.email}")
        return 0
    finally:
        await engine.dispose()


async def _run_bootstrap_default_admin() -> int:
    settings = get_settings()
    if not settings.bootstrap_default_admin:
        print("Public default Admin bootstrap is disabled")
        return 0
    email = normalize_email(settings.default_admin_email)
    try:
        async with Session() as db:
            _, created = await ensure_default_admin(
                db,
                email,
                settings.default_admin_password.get_secret_value(),
            )
        state = "created" if created else "already exists"
        print(f"Default Admin {state}: {email}")
        return 0
    finally:
        await engine.dispose()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.cli")
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create-admin", help="Create an Admin account")
    create.add_argument("--email")
    reset = commands.add_parser("reset-admin-password", help="Reset an active Admin password")
    reset.add_argument("--email")
    commands.add_parser(
        "bootstrap-default-admin",
        help="Create the configured development-only public Admin if absent",
    )
    args = parser.parse_args(argv)
    try:
        if args.command in {"create-admin", "reset-admin-password"}:
            return asyncio.run(
                _run_admin_password_command(
                    args.email, reset=args.command == "reset-admin-password"
                )
            )
        if args.command == "bootstrap-default-admin":
            return asyncio.run(_run_bootstrap_default_admin())
    except (EOFError, KeyboardInterrupt):
        print("Admin creation cancelled")
        return 1
    except ValueError as error:
        print(f"Error: {error}")
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
