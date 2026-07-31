from pydantic import SecretStr

from shrimpcrab.config import DatabaseSettings, Settings
from shrimpcrab.memory.config import Settings as ProjectMemorySettings
from shrimpcrab.memory.shared import settings_from_backend


def test_memory_reuses_shared_database_configuration() -> None:
    backend = Settings(
        database=DatabaseSettings(
            dsn=SecretStr("postgresql+psycopg://user:pass@db/platform")
        )
    )
    configured = settings_from_backend(
        backend,
        ProjectMemorySettings(service_token="token"),
    )
    assert configured.database_url == "postgresql://user:pass@db/platform"
    assert configured.service_token == "token"


def test_explicit_memory_database_override_is_preserved() -> None:
    configured = settings_from_backend(
        Settings(),
        ProjectMemorySettings(
            database_url="postgresql://memory:memory@db/memory",
            service_token="token",
        ),
    )
    assert configured.database_url == "postgresql://memory:memory@db/memory"
