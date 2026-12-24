"""Environment configuration with local-first defaults.

The same code runs with zero infrastructure (SQLite + in-memory cache) and
with production services (PostgreSQL + Redis) purely through env vars.
"""

from functools import lru_cache
from typing import Any

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def normalize_database_url(url: str) -> str:
    """Turn cloud-provider URLs into SQLAlchemy async URLs.

    Render/Railway/Heroku hand out ``postgres://`` URLs; SQLAlchemy 2.0 needs
    an explicit async driver. Local ``sqlite://`` gets ``aiosqlite`` for the
    same reason.
    """
    value = url.strip()
    if value.startswith("postgres://"):
        return "postgresql+asyncpg://" + value[len("postgres://") :]
    if value.startswith("postgresql://"):
        return "postgresql+asyncpg://" + value[len("postgresql://") :]
    if value.startswith("sqlite://") and not value.startswith("sqlite+aiosqlite://"):
        return "sqlite+aiosqlite://" + value[len("sqlite://") :]
    return value


class Settings(BaseSettings):
    """Runtime settings read from env vars and an optional local ``.env``."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_name: str = "DataGuard"
    environment: str = "local"
    debug: bool = False

    # Local defaults: no database server, no Redis server required.
    database_url: str = "sqlite+aiosqlite:///./dataguard.db"
    redis_url: str | None = None

    jwt_secret: str = "local-dev-secret-change-me-before-deploying-dataguard"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 720

    port: int = 8000
    cors_origins: str = ""

    # SLA / cache / rate limiting.
    sla_cache_ttl_seconds: int = 30
    sla_heartbeat_seconds: int = 60
    # How often the live-pull scheduler wakes to check which Live data API
    # datasets are due for their next auto-pull (per-dataset interval is
    # 1–15 minutes, configured on the dataset).
    live_pull_tick_seconds: int = 30
    # Master switch for the background live-stream/minute-pull scheduler.
    live_stream_scheduler_enabled: bool = True
    rate_limit_max_requests: int = 60
    rate_limit_window_seconds: int = 60
    idempotency_ttl_seconds: int = 86_400

    # Uploads are streamed to a temp file; only this much RAM is used while
    # copying. Parsing is lazy via Polars, so large files stay bounded.
    max_upload_mb: int = 100
    max_quarantine_rows: int = 10_000

    # One-click demo login: a stable per-device (or per-IP) identity maps to
    # one workspace that persists until its TTL expires. Disable for private
    # deployments.
    demo_login_enabled: bool = True
    demo_login_ttl_hours: int = 24
    demo_login_max_per_hour: int = 10

    # Optional OpenAI-compatible LLM. Empty key -> deterministic local agent.
    llm_api_key: str = ""
    llm_base_url: str = "https://api.groq.com/openai/v1"
    llm_model: str = "openai/gpt-oss-120b"

    # Optional Slack/Discord-compatible webhook for SLA breaches.
    webhook_url: str | None = None

    @field_validator("database_url")
    @classmethod
    def _normalize_db_url(cls, value: str) -> str:
        return normalize_database_url(value)

    @field_validator("redis_url", "webhook_url", mode="before")
    @classmethod
    def _blank_optional_urls(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("llm_base_url")
    @classmethod
    def _strip_llm_base(cls, value: str) -> str:
        return value.strip().rstrip("/")

    @model_validator(mode="after")
    def _validate_limits(self) -> "Settings":
        if self.max_upload_mb <= 0:
            raise ValueError("MAX_UPLOAD_MB must be positive")
        if self.rate_limit_max_requests <= 0:
            raise ValueError("RATE_LIMIT_MAX_REQUESTS must be positive")
        if self.sla_heartbeat_seconds <= 0:
            raise ValueError("SLA_HEARTBEAT_SECONDS must be positive")
        if self.live_pull_tick_seconds <= 0:
            raise ValueError("LIVE_PULL_TICK_SECONDS must be positive")
        if self.demo_login_ttl_hours <= 0:
            raise ValueError("DEMO_LOGIN_TTL_HOURS must be positive")
        if self.demo_login_max_per_hour <= 0:
            raise ValueError("DEMO_LOGIN_MAX_PER_HOUR must be positive")
        return self

    @property
    def max_upload_bytes(self) -> int:
        return self.max_upload_mb * 1024 * 1024

    @property
    def llm_enabled(self) -> bool:
        return bool(self.llm_api_key.strip())

    @property
    def allowed_origins(self) -> list[str]:
        """CORS is opt-in: same-origin deployments need no extra config."""
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]

    @property
    def is_local(self) -> bool:
        return self.environment.strip().lower() in {"local", "dev", "development"}


@lru_cache
def get_settings() -> Settings:
    """Process-wide settings singleton (tests override env before import)."""
    return Settings()
