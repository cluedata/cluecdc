import pytest
from cryptography.fernet import Fernet
from scripts import compose_secrets
from sqlalchemy.engine import make_url

from app.core.config import get_settings


@pytest.fixture
def paths(tmp_path):
    directory = tmp_path / "secrets"
    data = tmp_path / "data"
    directory.mkdir()
    (data / "metadata").mkdir(parents=True)
    return directory, data


def test_fresh_credentials_fill_missing_values_and_reuse_stored_files(paths):
    directory, data = paths
    configured = {"SESSION_SECRET": "explicit session credential"}
    generated = compose_secrets.plan(directory, data, configured)
    assert set(generated) == set(compose_secrets.CORE) - set(configured)
    assert len({value for value, _ in generated.values()}) == 3
    Fernet(generated["SECRET_ENCRYPTION_KEY"][0].encode())
    for key, (value, _) in generated.items():
        (directory / key).write_text(value, encoding="utf-8")
    (data / "metadata" / "PG_VERSION").touch()
    assert compose_secrets.plan(directory, data, configured) == {}


def test_existing_install_requires_original_credentials(paths):
    directory, data = paths
    (data / "metadata" / "PG_VERSION").touch()
    config = {name: compose_secrets.generate(name) for name in compose_secrets.CORE}
    assert compose_secrets.plan(directory, data, config) == {}
    for name in config:
        with pytest.raises(compose_secrets.InitializationError, match="Existing metadata data"):
            compose_secrets.plan(directory, data, {k: v for k, v in config.items() if k != name})
    assert not list(directory.iterdir())


def test_conflicting_override_does_not_replace_a_generated_credential(paths):
    directory, data = paths
    key = directory / "CONNECT_SECRET_TOKEN"
    original = compose_secrets.generate(key.name)
    key.write_text(original, encoding="utf-8")
    override = compose_secrets.generate(key.name)
    with pytest.raises(compose_secrets.InitializationError, match="conflicts") as error:
        compose_secrets.plan(directory, data, {key.name: override})
    assert original not in str(error.value) and override not in str(error.value)
    assert key.read_text(encoding="utf-8") == original


@pytest.mark.parametrize(
    ("config", "message"),
    [
        ({"ENVIRONMENT": "production"}, "Production requires explicit"),
        ({"SECRET_ENCRYPTION_KEY": "invalid"}, "valid Fernet key"),
        ({"CONNECT_SECRET_TOKEN": "short"}, "at least 32 characters"),
    ],
)
def test_invalid_credentials_fail_before_writing(paths, config, message):
    with pytest.raises(compose_secrets.InitializationError, match=message):
        compose_secrets.plan(*paths, config)
    assert not list(paths[0].iterdir())


def test_demo_credentials_are_generated_only_for_new_fixtures(paths):
    directory, data = paths
    (data / "postgres-demo").mkdir()
    generated = compose_secrets.plan(directory, data, {})
    assert set(generated) == set(compose_secrets.CORE) | set(compose_secrets.DEMO["postgres-demo"])
    assert all(
        generated[name][1] == compose_secrets.DEMO_GROUP
        for name in compose_secrets.DEMO["postgres-demo"]
    )
    (data / "postgres-demo" / "PG_VERSION").touch()
    with pytest.raises(compose_secrets.InitializationError, match="Existing postgres-demo data"):
        compose_secrets.plan(directory, data, {})


def test_application_loads_files_and_encodes_an_explicit_database_password(paths, monkeypatch):
    directory, _ = paths
    monkeypatch.setenv("CLUECDC_COMPOSE_SECRETS_DIR", str(directory))
    monkeypatch.delenv("DATABASE_URL", raising=False)
    password = "symbols-@:/?#%"
    monkeypatch.setenv("CLUECDC_METADATA_PASSWORD", password)
    expected = {}
    for setting in ("SECRET_ENCRYPTION_KEY", "SESSION_SECRET", "CONNECT_SECRET_TOKEN"):
        monkeypatch.setenv(setting, "")
        expected[setting] = compose_secrets.generate(setting)
        (directory / setting).write_text(expected[setting], encoding="utf-8")
    get_settings.cache_clear()
    try:
        settings = get_settings()
        assert make_url(settings.database_url).password == password
        for setting, value in expected.items():
            assert getattr(settings, setting.lower()).get_secret_value() == value
    finally:
        get_settings.cache_clear()
