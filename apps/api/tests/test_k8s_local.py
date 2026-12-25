import base64
import shutil
from pathlib import Path

import pytest
from cryptography.fernet import Fernet
from scripts.deployment_validation import render, validate
from scripts.k8s_local_secrets import SecretError, ensure_values
from sqlalchemy.engine import make_url

K8S = Path(__file__).resolve().parents[3] / "deploy" / "kubernetes"


def encoded(values):
    return {
        "data": {key: base64.b64encode(value.encode()).decode() for key, value in values.items()}
    }


def test_core_secret_generation_and_reload():
    values = ensure_values("cluecdc-secrets", "cluecdc", {})
    assert make_url(values["database-url"]).password == values["metadata-password"]
    Fernet(values["secret-encryption-key"].encode())
    assert (
        len(
            {
                values[key]
                for key in ("secret-encryption-key", "connect-secret-token", "session-secret")
            }
        )
        == 3
    )
    assert ensure_values("cluecdc-secrets", "cluecdc", {}, encoded(values)) == values


def test_explicit_postgresql_password_is_url_encoded_and_conflicts_are_redacted():
    password = "example-only-@:/?#%"
    values = ensure_values("cluecdc-secrets", "custom", {"METADATA_PASSWORD": password})
    assert make_url(values["database-url"]).password == password
    with pytest.raises(SecretError, match="METADATA_PASSWORD conflicts") as error:
        ensure_values(
            "cluecdc-secrets", "custom", {"METADATA_PASSWORD": "a-different-value"}, encoded(values)
        )
    assert password not in str(error.value) and "a-different-value" not in str(error.value)


def test_incomplete_or_inconsistent_existing_secret_fails_without_regeneration():
    values = ensure_values("cluecdc-secrets", "cluecdc", {})
    values.pop("session-secret")
    with pytest.raises(SecretError, match="session-secret"):
        ensure_values("cluecdc-secrets", "cluecdc", {}, encoded(values))
    with pytest.raises(SecretError, match="disagree"):
        ensure_values(
            "cluecdc-secrets",
            "cluecdc",
            {
                "DATABASE_URL": "postgresql+asyncpg://cluecdc:wrong@cluecdc-metadata/cluecdc",
                "METADATA_PASSWORD": "other",
            },
        )


def test_admin_secret_defaults_override_and_fixed_opt_in():
    name = "cluecdc-local-admin"
    values = ensure_values(name, "cluecdc", {})
    assert values["email"] == "admin@cluecdc.local" and len(values["password"]) >= 24
    assert ensure_values(name, "cluecdc", {}, encoded(values)) == values
    assert (
        ensure_values(name, "cluecdc", {"DEFAULT_ADMIN_EMAIL": " Admin@Example.TEST "})["email"]
        == "admin@example.test"
    )
    with pytest.raises(SecretError, match="requires CLUECDC_FIXED_ADMIN_PASSWORD=1"):
        ensure_values(name, "cluecdc", {"DEFAULT_ADMIN_PASSWORD": "cluecdc-admin"})
    assert (
        ensure_values(name, "cluecdc", {"CLUECDC_FIXED_ADMIN_PASSWORD": "1"})["password"]
        == "cluecdc-admin"
    )


@pytest.mark.skipif(not shutil.which("kubectl"), reason="kubectl needed to render Kustomize")
def test_local_overlay_security_dependencies_and_production_contract():
    production = render(K8S)
    assert production == render(K8S / "overlays" / "production")
    assert not validate(production)
    local = {
        (item["kind"], item["metadata"]["name"]): item
        for item in render(K8S / "overlays" / "local")
    }
    assert not any(kind in {"Ingress", "Secret"} for kind, _ in local)
    ns = local["Namespace", "cluecdc"]["metadata"]["labels"]
    assert all(
        ns[f"pod-security.kubernetes.io/{mode}"] == "restricted"
        for mode in ("enforce", "warn", "audit")
    )
    config = local["ConfigMap", "cluecdc-config"]["data"]
    assert config["ENVIRONMENT"] == "development" and config["AUTH_MODE"] == "session"
    assert config["ENFORCE_SESSION_ORIGIN"] == "true"
    assert config["PUBLIC_URL"] == "http://localhost:3000"
    assert local["NetworkPolicy", "default-deny-ingress"]["spec"]["policyTypes"] == ["Ingress"]
    assert "initContainers" not in local["Deployment", "cluecdc-api"]["spec"]["template"]["spec"]
    workloads = {
        item["metadata"]["name"]: item["spec"]["template"]["spec"]
        for (kind, _), item in local.items()
        if kind in {"Deployment", "StatefulSet", "Job"}
    }
    assert set(workloads) == {
        "cluecdc-api",
        "cluecdc-worker",
        "cluecdc-web",
        "cluecdc-metadata",
        "kafka",
        "kafka-connect",
        "cluecdc-admin",
        "cluecdc-migrate",
    }
    for pod in workloads.values():
        assert pod["automountServiceAccountToken"] is False
        assert pod["securityContext"]["runAsNonRoot"] is True
        assert pod["securityContext"]["seccompProfile"]["type"] == "RuntimeDefault"
        (container,) = pod["containers"]
        assert container["securityContext"]["allowPrivilegeEscalation"] is False
        assert container["securityContext"]["capabilities"]["drop"] == ["ALL"]
        if container["image"].startswith("cluecdc-local-"):
            assert container["imagePullPolicy"] == "Never"
