"""Validated configuration for every ShrimpCrab backend role."""

from enum import StrEnum
from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, Field, HttpUrl, PositiveInt, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Environment(StrEnum):
    """Supported deployment environments."""

    LOCAL = "local"
    TEST = "test"
    STAGING = "staging"
    PRODUCTION = "production"


class StorageBackend(StrEnum):
    """Supported durable storage providers."""

    LOCAL = "local"
    S3 = "s3"


class WebSettings(BaseModel):
    """ASGI web-role settings."""

    host: str = "127.0.0.1"
    port: int = Field(default=3001, ge=1, le=65535)
    websocket_port: int = Field(default=3003, ge=1, le=65535)
    workers: PositiveInt = 1
    public_url: HttpUrl | None = None
    graceful_shutdown_seconds: PositiveInt = 30


class WorkerSettings(BaseModel):
    """Durable worker acquisition and lease settings."""

    workflow_concurrency: PositiveInt = 4
    memory_concurrency: PositiveInt = 2
    poll_interval_seconds: float = Field(default=0.5, gt=0, le=60)
    heartbeat_seconds: PositiveInt = 10
    lease_seconds: PositiveInt = 45
    shutdown_grace_seconds: PositiveInt = 30

    @model_validator(mode="after")
    def lease_exceeds_heartbeat_window(self) -> Self:
        if self.lease_seconds <= self.heartbeat_seconds * 2:
            raise ValueError("lease_seconds must exceed two heartbeat intervals")
        return self


class DatabaseSettings(BaseModel):
    """PostgreSQL connectivity and pool settings."""

    dsn: SecretStr = SecretStr("postgresql+psycopg://shrimpcrab:shrimpcrab@localhost/shrimpcrab")
    pool_size: PositiveInt = 10
    max_overflow: int = Field(default=20, ge=0)
    pool_timeout_seconds: PositiveInt = 30
    statement_timeout_ms: PositiveInt = 30_000

    @model_validator(mode="after")
    def require_postgresql(self) -> Self:
        if not self.dsn.get_secret_value().startswith(("postgresql://", "postgresql+psycopg://")):
            raise ValueError("database dsn must use PostgreSQL with psycopg")
        return self


class StorageSettings(BaseModel):
    """Local-development and S3-compatible object-store settings."""

    backend: StorageBackend = StorageBackend.LOCAL
    local_root: Path = Path("./data/object-store")
    bucket: str = "shrimpcrab"
    endpoint_url: HttpUrl | None = None
    region: str = "us-east-1"
    access_key_id: SecretStr | None = None
    secret_access_key: SecretStr | None = None
    multipart_threshold_bytes: PositiveInt = 8 * 1024 * 1024
    max_attempts: PositiveInt = 4

    @model_validator(mode="after")
    def validate_s3_credentials(self) -> Self:
        if self.backend is StorageBackend.S3 and (
            self.access_key_id is None or self.secret_access_key is None
        ):
            raise ValueError("S3 storage requires access_key_id and secret_access_key")
        return self


class JwtSettings(BaseModel):
    """Legacy-compatible JWT verification and issuance settings."""

    secret: SecretStr = SecretStr("local-development-jwt-secret-change-me")
    algorithm: str = "HS256"
    issuer: str = "shrimpcrab"
    audience: str = "shrimpcrab-client"
    access_token_minutes: PositiveInt = 7 * 24 * 60
    clock_skew_seconds: int = Field(default=30, ge=0, le=300)


class EncryptionSettings(BaseModel):
    """Envelope-encryption root key settings."""

    active_key_id: str = "local-v1"
    master_key: SecretStr = SecretStr("local-development-encryption-key-change-me")


class AgentRuntimeSettings(BaseModel):
    """External Agent CLI process boundary settings."""

    temp_root: Path = Path("./data/runtime")
    session_root: Path = Path("./data/agent-sessions")
    invocation_timeout_seconds: PositiveInt = 1800
    termination_grace_seconds: PositiveInt = 10
    max_output_bytes: PositiveInt = 16 * 1024 * 1024
    allowed_environment: tuple[str, ...] = (
        "PATH",
        "LANG",
        "LC_ALL",
        "TERM",
        "TMPDIR",
    )
    enabled_adapters: tuple[str, ...] = ("codex", "claude-code", "openclaw", "generic")


class AdkSettings(BaseModel):
    """ADK adapter policy and runtime limits."""

    enabled: bool = True
    max_graph_nodes: PositiveInt = 256
    max_concurrency: PositiveInt = 16
    max_iterations: PositiveInt = 100
    state_bytes_limit: PositiveInt = 4 * 1024 * 1024


class MemorySettings(BaseModel):
    """Project Memory gateway settings."""

    enabled: bool = True
    provider: Literal["legacy", "mem0"] = "legacy"
    retrieval_timeout_ms: PositiveInt = 750
    retrieval_limit: PositiveInt = 20
    enqueue_timeout_ms: PositiveInt = 250
    fail_open_on_retrieval_error: bool = True
    service_token: SecretStr = SecretStr("local-memory-service-token-change-me")
    mem0_mode: Literal["platform", "oss"] = "platform"
    mem0_base_url: str = "https://api.mem0.ai"
    mem0_api_key: SecretStr = SecretStr("")
    mem0_timeout_seconds: float = Field(default=30.0, gt=0, le=300)
    mem0_app_prefix: str = "agentmesh"

    @model_validator(mode="after")
    def validate_mem0(self) -> Self:
        if not self.mem0_base_url.startswith(("http://", "https://")):
            raise ValueError("Mem0 base URL must use HTTP or HTTPS")
        if not self.mem0_app_prefix.strip():
            raise ValueError("Mem0 app prefix must not be empty")
        return self


class FeishuSettings(BaseModel):
    """Feishu channel-gateway settings.

    WebSocket is the default transport so a deployed worker can receive
    events without exposing a public callback endpoint.  The existing HTTP
    callback remains available as a fallback and for Feishu verification.
    """

    websocket_enabled: bool = True
    reconcile_seconds: PositiveInt = Field(default=15, le=300)


class CorsSettings(BaseModel):
    """Browser-origin policy."""

    allowed_origins: tuple[str, ...] = (
        "http://localhost:3000",
        "http://127.0.0.1:3000",
    )
    allow_credentials: bool = True
    allowed_methods: tuple[str, ...] = ("GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS")
    allowed_headers: tuple[str, ...] = ("Authorization", "Content-Type", "X-Correlation-ID")

    @model_validator(mode="after")
    def forbid_credentialed_wildcard(self) -> Self:
        if self.allow_credentials and "*" in self.allowed_origins:
            raise ValueError("credentialed CORS cannot use a wildcard origin")
        return self


class LimitSettings(BaseModel):
    """Resource and request safety limits."""

    request_body_bytes: PositiveInt = 2 * 1024 * 1024
    upload_bytes: PositiveInt = 512 * 1024 * 1024
    project_import_entries: PositiveInt = 10_000
    project_import_timeout_seconds: PositiveInt = 180
    archive_entries: PositiveInt = 10_000
    archive_uncompressed_bytes: PositiveInt = 2 * 1024 * 1024 * 1024
    websocket_frame_bytes: PositiveInt = 2 * 1024 * 1024
    workflow_events_per_execution: PositiveInt = 1_000_000


class RetentionSettings(BaseModel):
    """Durable and ephemeral data retention."""

    workflow_events_days: PositiveInt = 90
    audit_days: PositiveInt = 365
    job_history_days: PositiveInt = 30
    temporary_workspace_hours: PositiveInt = 24
    incomplete_upload_hours: PositiveInt = 24
    migration_evidence_days: PositiveInt = 30


class Settings(BaseSettings):
    """Root settings loaded from `SHRIMPCRAB_*` environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="SHRIMPCRAB_",
        env_nested_delimiter="__",
        case_sensitive=False,
        extra="forbid",
    )

    environment: Environment = Environment.LOCAL
    web: WebSettings = WebSettings()
    worker: WorkerSettings = WorkerSettings()
    database: DatabaseSettings = DatabaseSettings()
    storage: StorageSettings = StorageSettings()
    jwt: JwtSettings = JwtSettings()
    encryption: EncryptionSettings = EncryptionSettings()
    agent_runtime: AgentRuntimeSettings = AgentRuntimeSettings()
    adk: AdkSettings = AdkSettings()
    memory: MemorySettings = MemorySettings()
    feishu: FeishuSettings = FeishuSettings()
    cors: CorsSettings = CorsSettings()
    limits: LimitSettings = LimitSettings()
    retention: RetentionSettings = RetentionSettings()

    @model_validator(mode="after")
    def enforce_production_boundaries(self) -> Self:
        if self.environment is not Environment.PRODUCTION:
            return self
        if self.storage.backend is not StorageBackend.S3:
            raise ValueError("production requires S3-compatible durable storage")
        if len(self.jwt.secret.get_secret_value()) < 32:
            raise ValueError("production JWT secret must contain at least 32 characters")
        if len(self.encryption.master_key.get_secret_value()) < 32:
            raise ValueError("production encryption master key must contain at least 32 characters")
        return self


def load_settings() -> Settings:
    """Load and validate settings once at a role's composition root."""

    return Settings()
