"""Configuration validation tests."""

import pytest
from pydantic import SecretStr, ValidationError

from shrimpcrab.config import (
    CorsSettings,
    DatabaseSettings,
    Environment,
    Settings,
    StorageBackend,
    StorageSettings,
    WorkerSettings,
    load_settings,
)


@pytest.mark.unit
def test_local_defaults_are_valid() -> None:
    settings = Settings()

    assert settings.environment is Environment.LOCAL
    assert settings.web.port == 3001
    assert settings.database.dsn.get_secret_value().startswith("postgresql+psycopg://")


@pytest.mark.unit
def test_nested_environment_values_are_loaded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SHRIMPCRAB_WEB__PORT", "4310")
    monkeypatch.setenv("SHRIMPCRAB_WORKER__WORKFLOW_CONCURRENCY", "7")

    settings = Settings()

    assert settings.web.port == 4310
    assert settings.worker.workflow_concurrency == 7


@pytest.mark.unit
def test_worker_lease_must_cover_two_heartbeats() -> None:
    with pytest.raises(ValidationError, match="two heartbeat intervals"):
        WorkerSettings(heartbeat_seconds=10, lease_seconds=20)


@pytest.mark.unit
def test_database_rejects_non_postgresql_dsn() -> None:
    with pytest.raises(ValidationError, match="must use PostgreSQL"):
        DatabaseSettings(dsn=SecretStr("sqlite:///legacy.db"))


@pytest.mark.unit
def test_s3_requires_credentials() -> None:
    with pytest.raises(ValidationError, match="requires access_key_id"):
        StorageSettings(backend=StorageBackend.S3)


@pytest.mark.unit
def test_credentialed_cors_rejects_wildcard() -> None:
    with pytest.raises(ValidationError, match="wildcard"):
        CorsSettings(allowed_origins=("*",), allow_credentials=True)


@pytest.mark.unit
def test_production_rejects_local_storage() -> None:
    with pytest.raises(ValidationError, match="requires S3"):
        Settings(environment=Environment.PRODUCTION)


@pytest.mark.unit
def test_production_accepts_s3_with_credentials() -> None:
    settings = Settings(
        environment=Environment.PRODUCTION,
        storage=StorageSettings(
            backend=StorageBackend.S3,
            access_key_id=SecretStr("fixture-access"),
            secret_access_key=SecretStr("fixture-secret"),
        ),
    )

    assert settings.storage.backend is StorageBackend.S3


@pytest.mark.unit
def test_load_settings_uses_validated_root(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SHRIMPCRAB_WEB__PORT", "4010")

    assert load_settings().web.port == 4010
