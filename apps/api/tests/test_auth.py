from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from argon2 import PasswordHasher
from sqlalchemy import select

from app.api.auth import token_hash
from app.cli import create_admin, ensure_default_admin, reset_admin_password
from app.core.auth import session_token_hash
from app.core.config import get_settings
from app.models.entities import AuthSession, Invite, User

PASSWORD = "a long test passphrase"


@pytest.fixture(autouse=True)
def session_auth(monkeypatch):
    monkeypatch.setattr(get_settings(), "auth_mode", "session")


async def add_user(db_factory, email: str, role: str, status: str = "ACTIVE") -> User:
    async with db_factory() as db:
        user = User(
            email=email,
            password_hash=PasswordHasher().hash(PASSWORD),
            role=role,
            status=status,
        )
        db.add(user)
        await db.commit()
        await db.refresh(user)
        return user


async def sign_in(client, email: str, password: str = PASSWORD):
    return await client.post("/api/v1/auth/login", json={"email": email, "password": password})


async def test_create_first_admin_normalizes_email_and_hashes_password(db_factory):
    async with db_factory() as db:
        user = await create_admin(db, "  ADMIN@Example.COM ", PASSWORD)
        assert user.email == "admin@example.com"
        assert user.role == "ADMIN" and user.status == "ACTIVE"
        assert user.password_hash != PASSWORD
        assert PasswordHasher().verify(user.password_hash, PASSWORD)


async def test_default_admin_bootstrap_is_idempotent_and_can_login(client, db_factory):
    async with db_factory() as db:
        created, was_created = await ensure_default_admin(
            db, " ADMIN@ClueCDC.Local ", "cluecdc-admin"
        )
        existing, was_created_again = await ensure_default_admin(
            db, "admin@cluecdc.local", "a different password"
        )
        assert was_created is True
        assert was_created_again is False
        assert created.id == existing.id
        assert PasswordHasher().verify(existing.password_hash, "cluecdc-admin")
    response = await sign_in(client, "admin@cluecdc.local", "cluecdc-admin")
    assert response.status_code == 200
    assert response.json()["user"]["role"] == "ADMIN"


async def test_login_session_logout_and_generic_failures(client, db_factory):
    await add_user(db_factory, "admin@example.com", "ADMIN")
    unknown = await sign_in(client, "missing@example.com", "incorrect password")
    wrong = await sign_in(client, "admin@example.com", "incorrect password")
    assert unknown.status_code == wrong.status_code == 401
    assert unknown.json()["error"]["message"] == "Invalid email or password."
    assert wrong.json()["error"]["message"] == "Invalid email or password."

    logged_in = await sign_in(client, "ADMIN@example.com")
    assert logged_in.status_code == 200
    assert "HttpOnly" in logged_in.headers["set-cookie"]
    session = await client.get("/api/v1/auth/session")
    assert session.status_code == 200
    assert session.json()["role"] == "Admin"

    assert (await client.post("/api/v1/auth/logout")).status_code == 204
    assert (await client.get("/api/v1/auth/session")).status_code == 401


async def test_explicit_admin_password_reset_revokes_sessions_without_changing_role(
    client, db_factory
):
    email = "reset-admin@example.com"
    user = await add_user(db_factory, email, "ADMIN")
    assert (await sign_in(client, email)).status_code == 200
    async with db_factory() as db:
        await reset_admin_password(db, email, "new administrator passphrase")
        updated = await db.get(User, user.id)
        assert updated.role == "ADMIN" and updated.status == "ACTIVE"
        assert PasswordHasher().verify(updated.password_hash, "new administrator passphrase")
    assert (await client.get("/api/v1/auth/session")).status_code == 401
    assert (await sign_in(client, email)).status_code == 401
    assert (await sign_in(client, email, "new administrator passphrase")).status_code == 200


async def test_logout_requires_authentication_and_revokes_only_current_session(client, db_factory):
    """SEC-05: logout is authenticated and cannot revoke another browser's session."""
    await add_user(db_factory, "admin@example.com", "ADMIN")
    assert (await client.post("/api/v1/auth/logout")).status_code == 401
    await sign_in(client, "admin@example.com")
    first_token = client.cookies.get("cluecdc_session")
    await sign_in(client, "admin@example.com")
    second_token = client.cookies.get("cluecdc_session")
    assert first_token != second_token
    assert (await client.post("/api/v1/auth/logout")).status_code == 204
    assert (await client.get("/api/v1/auth/session")).status_code == 401
    assert (
        await client.get(
            "/api/v1/auth/session", headers={"Cookie": f"cluecdc_session={first_token}"}
        )
    ).status_code == 200


async def test_local_session_origin_policy_keeps_http_cookies_and_blocks_foreign_writes(
    client, db_factory, monkeypatch
):
    settings = get_settings()
    monkeypatch.setattr(settings, "environment", "development")
    monkeypatch.setattr(settings, "enforce_session_origin", True)
    monkeypatch.setattr(settings, "cors_origins", ["http://localhost:3010"])
    await add_user(db_factory, "origin-admin@example.com", "ADMIN")
    assert (await sign_in(client, "origin-admin@example.com")).status_code == 403
    authorized = {"Origin": "http://localhost:3010"}
    login = await client.post(
        "/api/v1/auth/login",
        json={"email": "origin-admin@example.com", "password": PASSWORD},
        headers=authorized,
    )
    assert login.status_code == 200 and "Secure" not in login.headers["set-cookie"]
    assert (
        await client.post("/api/v1/auth/logout", headers={"Origin": "https://example.invalid"})
    ).status_code == 403
    assert (await client.get("/api/v1/auth/session")).status_code == 200
    assert (await client.post("/api/v1/auth/logout", headers=authorized)).status_code == 204
    assert (await client.get("/api/v1/auth/session")).status_code == 401


async def test_production_cookie_and_csrf_origin_enforcement(client, db_factory, monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "environment", "production")
    monkeypatch.setattr(settings, "public_url", "https://cluecdc.example.com")
    monkeypatch.setattr(settings, "cors_origins", ["https://cluecdc.example.com"])
    await add_user(db_factory, "admin@example.com", "ADMIN")

    rejected_login = await sign_in(client, "admin@example.com")
    assert rejected_login.status_code == 403
    assert rejected_login.json()["error"]["code"] == "CSRF_ORIGIN_REJECTED"

    logged_in = await client.post(
        "/api/v1/auth/login",
        json={"email": "admin@example.com", "password": PASSWORD},
        headers={"Origin": "https://cluecdc.example.com"},
    )
    assert logged_in.status_code == 200
    cookie = logged_in.headers["set-cookie"]
    assert all(value in cookie for value in ["HttpOnly", "Secure", "SameSite=lax", "Path=/"])
    assert "Max-Age=" in cookie and "expires=" in cookie.lower()
    cookie_header = f"cluecdc_session={client.cookies.get('cluecdc_session')}"

    forged = await client.post(
        "/api/v1/auth/logout",
        headers={
            "Cookie": cookie_header,
            "Origin": "https://evil.example",
            "X-Forwarded-Host": "cluecdc.example.com",
            "X-Forwarded-Proto": "https",
        },
    )
    assert forged.status_code == 403
    assert (
        await client.get("/api/v1/auth/session", headers={"Cookie": cookie_header})
    ).status_code == 200

    logout = await client.post(
        "/api/v1/auth/logout",
        headers={"Origin": "https://cluecdc.example.com", "Cookie": cookie_header},
    )
    assert logout.status_code == 204


async def test_api_security_headers_are_set(client):
    response = await client.get("/api/v1/session")
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers["referrer-policy"] == "no-referrer"
    assert response.headers["cache-control"] == "no-store"


async def test_disabled_user_cannot_login(client, db_factory):
    await add_user(db_factory, "disabled@example.com", "OPS", "DISABLED")
    response = await sign_in(client, "disabled@example.com")
    assert response.status_code == 401
    assert response.json()["error"]["message"] == "Invalid email or password."


@pytest.mark.parametrize(
    "path",
    [
        "/api/v1/sources",
        "/api/v1/pipelines",
        "/api/v1/kafka/clusters",
        "/api/v1/alerts",
        "/api/v1/audit",
        "/api/v1/users",
    ],
)
async def test_protected_api_families_reject_unauthenticated_requests(client, path):
    assert (await client.get(path)).status_code == 401


async def test_expired_and_disabled_sessions_are_rejected(client, db_factory):
    user = await add_user(db_factory, "viewer@example.com", "VIEWER")
    expired_token = "expired-session-token"
    async with db_factory() as db:
        db.add(
            AuthSession(
                token_hash=session_token_hash(expired_token),
                user_id=user.id,
                expires_at=datetime.now(UTC) - timedelta(seconds=1),
            )
        )
        await db.commit()
    expired = await client.get(
        "/api/v1/auth/session", headers={"Cookie": f"cluecdc_session={expired_token}"}
    )
    assert expired.status_code == 401

    assert (await sign_in(client, user.email)).status_code == 200
    active_cookie = f"cluecdc_session={client.cookies.get('cluecdc_session')}"
    async with db_factory() as db:
        stored = await db.get(User, user.id)
        stored.status = "DISABLED"
        await db.commit()
    disabled = await client.get("/api/v1/auth/session", headers={"Cookie": active_cookie})
    assert disabled.status_code == 401


async def test_login_rate_limit_is_shared_through_metadata(client, db_factory):
    await add_user(db_factory, "admin@example.com", "ADMIN")
    for _ in range(5):
        assert (await sign_in(client, "admin@example.com", "wrong-password")).status_code == 401
    blocked = await sign_in(client, "admin@example.com")
    assert blocked.status_code == 429
    assert blocked.json()["error"]["code"] == "RATE_LIMITED"


async def test_admin_invites_and_invite_is_single_use(client, db_factory):
    await add_user(db_factory, "admin@example.com", "ADMIN")
    assert (await sign_in(client, "admin@example.com")).status_code == 200
    created = await client.post(
        "/api/v1/users/invite", json={"email": " Ops@Example.com ", "role": "OPS"}
    )
    assert created.status_code == 201
    raw_token = created.json()["invite_url"].rsplit("/", 1)[-1]

    validation = await client.get(f"/api/v1/invites/{raw_token}")
    assert validation.json() == {"email": "ops@example.com", "role": "OPS", "valid": True}
    accepted = await client.post(
        f"/api/v1/invites/{raw_token}/accept",
        json={"password": PASSWORD, "confirm_password": PASSWORD},
    )
    assert accepted.status_code == 200
    assert accepted.json()["user"]["status"] == "ACTIVE"
    assert (await client.get(f"/api/v1/invites/{raw_token}")).status_code == 404
    assert (
        await client.post(
            f"/api/v1/invites/{raw_token}/accept",
            json={"password": PASSWORD, "confirm_password": PASSWORD},
        )
    ).status_code == 404
    audit = (await client.get("/api/v1/audit")).text
    assert raw_token not in audit
    assert PASSWORD not in audit
    assert "USER_INVITED" in audit and "USER_ACTIVATED" in audit


async def test_invite_password_requires_only_eight_characters(client, db_factory):
    await add_user(db_factory, "admin@example.com", "ADMIN")
    assert (await sign_in(client, "admin@example.com")).status_code == 200
    created = await client.post(
        "/api/v1/users/invite",
        json={"email": "eight@example.com", "role": "VIEWER"},
    )
    raw_token = created.json()["invite_url"].rsplit("/", 1)[-1]

    too_short = await client.post(
        f"/api/v1/invites/{raw_token}/accept",
        json={"password": "1234567", "confirm_password": "1234567"},
    )
    assert too_short.status_code == 422
    accepted = await client.post(
        f"/api/v1/invites/{raw_token}/accept",
        json={"password": "12345678", "confirm_password": "12345678"},
    )
    assert accepted.status_code == 200


async def test_developer_mode_uses_persistent_admin_for_invites(client, db_factory, monkeypatch):
    admin = await add_user(db_factory, "admin@example.com", "ADMIN")
    monkeypatch.setattr(get_settings(), "auth_mode", "developer")

    created = await client.post(
        "/api/v1/users/invite",
        json={"email": "ops@example.com", "role": "OPS"},
    )

    assert created.status_code == 201
    async with db_factory() as db:
        invite = await db.scalar(select(Invite).where(Invite.email == "ops@example.com"))
        assert invite is not None
        assert invite.created_by == admin.id


async def test_expired_invite_is_rejected(client, db_factory):
    admin = await add_user(db_factory, "admin@example.com", "ADMIN")
    raw_token = "expired-test-token"
    async with db_factory() as db:
        db.add(
            Invite(
                email="ops@example.com",
                role="OPS",
                token_hash=token_hash(raw_token),
                expires_at=datetime.now(UTC) - timedelta(seconds=1),
                created_by=admin.id,
            )
        )
        await db.commit()
    assert (await client.get(f"/api/v1/invites/{raw_token}")).status_code == 404


@pytest.mark.parametrize("role", ["OPS", "VIEWER"])
async def test_non_admin_cannot_manage_users(client, db_factory, role):
    email = f"{role.lower()}@example.com"
    await add_user(db_factory, email, role)
    assert (await sign_in(client, email)).status_code == 200
    response = await client.post(
        "/api/v1/users/invite", json={"email": "new@example.com", "role": "VIEWER"}
    )
    assert response.status_code == 403


async def test_role_changes_and_role_boundaries(client, db_factory):
    admin = await add_user(db_factory, "admin@example.com", "ADMIN")
    target = await add_user(db_factory, "viewer@example.com", "VIEWER")
    assert (await sign_in(client, admin.email)).status_code == 200
    changed = await client.patch(f"/api/v1/users/{target.id}/role", json={"role": "OPS"})
    assert changed.status_code == 200 and changed.json()["role"] == "OPS"
    await client.post("/api/v1/auth/logout")

    assert (await sign_in(client, target.email)).status_code == 200
    permissions = (await client.get("/api/v1/auth/session")).json()["permissions"]
    assert "pipelines.write" in permissions
    assert "deliveries.admin" in permissions
    assert (await client.get("/api/v1/sources")).status_code == 200
    assert (await client.get("/api/v1/destinations")).status_code == 200
    assert (await client.post(f"/api/v1/pipelines/{uuid4()}/pause")).status_code != 403
    assert (await client.delete(f"/api/v1/pipelines/{uuid4()}")).status_code != 403
    assert (await client.delete(f"/api/v1/deliveries/{uuid4()}")).status_code != 403
    assert (
        await client.post(
            f"/api/v1/destinations/{uuid4()}/preview",
            json={"pipeline_id": str(uuid4())},
        )
    ).status_code != 403
    assert (await client.delete(f"/api/v1/sources/{uuid4()}")).status_code == 403
    assert (await client.delete(f"/api/v1/destinations/{uuid4()}")).status_code == 403
    assert (await client.get("/api/v1/alerts/summary")).status_code == 403
    assert (
        await client.post(
            "/api/v1/users/invite", json={"email": "blocked@example.com", "role": "VIEWER"}
        )
    ).status_code == 403

    async with db_factory() as db:
        target = await db.scalar(select(User).where(User.email == "viewer@example.com"))
        target.role = "VIEWER"
        await db.commit()
    assert (await client.get("/api/v1/monitoring/overview")).status_code == 200
    assert (await client.get("/api/v1/pipelines")).status_code == 200
    assert (await client.get("/api/v1/deliveries")).status_code == 200
    assert (await client.get("/api/v1/sources")).status_code == 403
    assert (await client.get("/api/v1/destinations")).status_code == 403
    assert (await client.post(f"/api/v1/pipelines/{uuid4()}/pause")).status_code == 403
    assert (await client.delete(f"/api/v1/pipelines/{uuid4()}")).status_code == 403
    assert (await client.delete(f"/api/v1/deliveries/{uuid4()}")).status_code == 403
    assert (
        await client.post(
            f"/api/v1/destinations/{uuid4()}/preview",
            json={"pipeline_id": str(uuid4())},
        )
    ).status_code == 403


async def test_role_change_revokes_existing_sessions(client, db_factory):
    admin = await add_user(db_factory, "admin@example.com", "ADMIN")
    target = await add_user(db_factory, "ops@example.com", "OPS")
    assert (await sign_in(client, target.email)).status_code == 200
    target_cookie = f"cluecdc_session={client.cookies.get('cluecdc_session')}"
    client.cookies.clear()
    assert (await sign_in(client, admin.email)).status_code == 200

    changed = await client.patch(f"/api/v1/users/{target.id}/role", json={"role": "VIEWER"})
    assert changed.status_code == 200
    assert (
        await client.get("/api/v1/auth/session", headers={"Cookie": target_cookie})
    ).status_code == 401


async def test_last_active_admin_cannot_be_demoted(client, db_factory):
    admin = await add_user(db_factory, "admin@example.com", "ADMIN")
    assert (await sign_in(client, admin.email)).status_code == 200
    response = await client.patch(f"/api/v1/users/{admin.id}/role", json={"role": "VIEWER"})
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "LAST_ADMIN"


async def test_admin_can_delete_another_user_but_not_self(client, db_factory):
    admin = await add_user(db_factory, "admin@example.com", "ADMIN")
    target = await add_user(db_factory, "viewer@example.com", "VIEWER")
    assert (await sign_in(client, admin.email)).status_code == 200

    assert (await client.delete(f"/api/v1/users/{target.id}")).status_code == 204
    assert (await client.delete(f"/api/v1/users/{admin.id}")).status_code == 409

    async with db_factory() as db:
        assert await db.get(User, target.id) is None
    audit = await client.get("/api/v1/audit")
    assert "USER_DELETED" in audit.text
