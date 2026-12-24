"""Pydantic v2 request/response contracts for the DataGuard API."""

from __future__ import annotations

import math
import re
from datetime import datetime
from typing import Any, Literal
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from app.models.db import AlertType, RunStatus, SourceType

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_UNSUPPORTED_REGEX = re.compile(r"\(\?[=!<]|\\[1-9]")


def _clean_columns(values: list[str]) -> list[str]:
    cleaned: list[str] = []
    for raw in values:
        name = str(raw).strip()
        if not name:
            raise ValueError("column names cannot be empty")
        if len(name) > 200:
            raise ValueError("column names must be at most 200 characters")
        if name not in cleaned:
            cleaned.append(name)
    return cleaned


class UserRegister(BaseModel):
    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=8, max_length=128)

    @field_validator("email")
    @classmethod
    def _valid_email(cls, value: str) -> str:
        email = value.strip().lower()
        if not _EMAIL_RE.fullmatch(email):
            raise ValueError("enter a valid email address")
        return email

    @field_validator("password")
    @classmethod
    def _bcrypt_safe_password(cls, value: str) -> str:
        # bcrypt only uses 72 bytes; reject longer passwords rather than
        # silently truncating them and making distinct passwords equivalent.
        if len(value.encode("utf-8")) > 72:
            raise ValueError("password must be at most 72 bytes")
        return value


class UserLogin(BaseModel):
    email: str = Field(min_length=1, max_length=320)
    password: str = Field(min_length=1, max_length=128)

    @field_validator("email")
    @classmethod
    def _normalize_email(cls, value: str) -> str:
        return value.strip().lower()


class DemoLoginIn(BaseModel):
    """Optional demo-login identity.

    The web UI sends a persistent per-device ``system_id`` (random UUID kept
    in localStorage) so a returning visitor lands back in the same demo
    workspace with their datasets intact. Omit it (curl/API clients) and the
    server falls back to the client IP as the demo identity.
    """

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    system_id: str | None = Field(default=None, max_length=128)


class UserOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    email: str
    created_at: datetime
    is_demo: bool = False


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user: UserOut


class NumericRange(BaseModel):
    model_config = ConfigDict(extra="forbid")

    min: float | None = None
    max: float | None = None

    @model_validator(mode="after")
    def _bounds(self) -> NumericRange:
        for value in (self.min, self.max):
            if value is not None and not math.isfinite(value):
                raise ValueError("numeric range bounds must be finite")
        if self.min is None and self.max is None:
            raise ValueError("numeric range needs at least one of min or max")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError("numeric range min cannot be greater than max")
        return self


class RuleConfig(BaseModel):
    """Declarative quality contract stored as JSON on a dataset.

    All columns referenced by a rule are automatically added to
    ``required_columns`` so schema drift is detected consistently.
    An empty RuleConfig is valid: rules are optional.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    required_columns: list[str] = Field(default_factory=list, max_length=200)
    non_null_columns: list[str] = Field(default_factory=list, max_length=200)
    unique_columns: list[str] = Field(default_factory=list, max_length=200)
    regex_rules: dict[str, str] = Field(default_factory=dict, max_length=50)
    numeric_ranges: dict[str, NumericRange] = Field(default_factory=dict, max_length=50)

    @field_validator("required_columns", "non_null_columns", "unique_columns")
    @classmethod
    def _clean_column_lists(cls, values: list[str]) -> list[str]:
        return _clean_columns(values)

    @field_validator("regex_rules")
    @classmethod
    def _clean_regex_rules(cls, value: dict[str, str]) -> dict[str, str]:
        cleaned: dict[str, str] = {}
        for raw_column, raw_pattern in value.items():
            column = str(raw_column).strip()
            pattern = str(raw_pattern).strip()
            if not column:
                raise ValueError("regex rule columns cannot be empty")
            if not pattern:
                raise ValueError(f"regex for '{column}' cannot be empty")
            if len(pattern) > 500:
                raise ValueError(f"regex for '{column}' must be at most 500 characters")
            if _UNSUPPORTED_REGEX.search(pattern):
                raise ValueError(
                    f"regex for '{column}' uses lookarounds/backreferences, "
                    "which the vectorized engine does not support"
                )
            try:
                re.compile(pattern)
            except re.error as exc:
                raise ValueError(f"invalid regex for '{column}': {exc}") from None
            cleaned[column] = pattern
        return cleaned

    @field_validator("numeric_ranges")
    @classmethod
    def _clean_range_keys(cls, value: dict[str, NumericRange]) -> dict[str, NumericRange]:
        cleaned: dict[str, NumericRange] = {}
        for raw_column, bounds in value.items():
            column = str(raw_column).strip()
            if not column:
                raise ValueError("numeric range columns cannot be empty")
            cleaned[column] = bounds
        return cleaned

    @model_validator(mode="after")
    def _ensure_referenced_columns_are_required(self) -> RuleConfig:
        referenced = [
            *self.non_null_columns,
            *self.unique_columns,
            *self.regex_rules.keys(),
            *self.numeric_ranges.keys(),
        ]
        for column in referenced:
            if column not in self.required_columns:
                self.required_columns.append(column)
        return self


class CheckOutcome(BaseModel):
    """Result of one of the three checks every validation run evaluates."""

    key: Literal["strict", "balanced", "baseline"]
    name: str
    description: str
    status: RunStatus
    total_rows: int
    valid_rows: int
    invalid_rows: int
    hard_failures: int = 0
    soft_failures: int = 0
    failure_summary: dict[str, int] = Field(default_factory=dict)


class SourceConfigIn(BaseModel):
    """Source-specific settings supplied when creating or editing a dataset."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    endpoint_url: str | None = Field(default=None, max_length=2048)
    format: Literal["auto", "csv", "parquet", "json"] = "auto"
    auth_header: str | None = Field(default=None, max_length=100)
    auth_token: str | None = Field(default=None, max_length=4096)
    bucket: str | None = Field(default=None, max_length=63)
    prefix: str | None = Field(default=None, max_length=512)
    region: str | None = Field(default=None, max_length=64)
    keep_latest_only: bool = False
    retention_minutes: int = Field(default=0, ge=0, le=525_600)
    # Live data API auto-pull timer: stream a fresh copy every
    # ``auto_pull_minutes`` (minute-wise, capped at 15), replacing the
    # previous runs/snapshots with the newest pull.
    auto_pull_enabled: bool = True
    auto_pull_minutes: int = Field(default=15, ge=1, le=15)
    # Continuous live stream: fetch every ``stream_interval_seconds``
    # (default 1s), keep only the rolling ``stream_window_minutes``
    # window (default and maximum 15, tagged "Last 15 min"), deleting
    # older points as new ones arrive. When enabled it supersedes the
    # minute auto-pull timer above.
    stream_enabled: bool = True
    stream_interval_seconds: int = Field(default=1, ge=1, le=60)
    stream_window_minutes: int = Field(default=15, ge=1, le=15)

    @field_validator(
        "endpoint_url", "auth_header", "bucket", "prefix", "region", mode="before"
    )
    @classmethod
    def _blank_to_none(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("endpoint_url")
    @classmethod
    def _valid_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("endpoint_url must be a valid http:// or https:// URL")
        return value

    def validate_for(self, source_type: SourceType) -> SourceConfigIn:
        if source_type == SourceType.API:
            if not self.endpoint_url:
                raise ValueError("endpoint_url is required for a Live data API dataset")
            if self.auth_token and not self.auth_header:
                raise ValueError("auth_header is required when auth_token is provided")
        elif source_type == SourceType.S3 and not self.bucket:
            raise ValueError("bucket is required for an S3 trigger dataset")
        return self

    def to_storage(self, source_type: SourceType | None = None) -> dict[str, Any]:
        """Serialize only the fields relevant to the configured source type."""
        retention = {
            "keep_latest_only": self.keep_latest_only,
            "retention_minutes": self.retention_minutes,
        }
        if source_type == SourceType.API:
            data: dict[str, Any] = {
                "endpoint_url": self.endpoint_url,
                "format": self.format,
                "auto_pull_enabled": self.auto_pull_enabled,
                "auto_pull_minutes": self.auto_pull_minutes,
                "stream_enabled": self.stream_enabled,
                "stream_interval_seconds": self.stream_interval_seconds,
                "stream_window_minutes": self.stream_window_minutes,
                **retention,
            }
            if self.auth_header:
                data["auth_header"] = self.auth_header
            if self.auth_token:
                data["auth_token"] = self.auth_token
            return data
        if source_type == SourceType.S3:
            return {
                "bucket": self.bucket,
                "prefix": self.prefix or "",
                "region": self.region or "",
                **retention,
            }
        if source_type == SourceType.UPLOAD:
            return dict(retention)
        return {
            key: value
            for key, value in self.model_dump(mode="json").items()
            if value is not None
        }


class SourceConfigOut(BaseModel):
    """Public (secret-free) view of a dataset's source configuration."""

    endpoint_url: str | None = None
    format: str | None = None
    auth_header: str | None = None
    auth_configured: bool = False
    bucket: str | None = None
    prefix: str | None = None
    region: str | None = None
    keep_latest_only: bool = False
    retention_minutes: int = 0
    auto_pull_enabled: bool = False
    auto_pull_minutes: int = 0
    stream_enabled: bool = False
    stream_interval_seconds: int = 0
    stream_window_minutes: int = 0

    @classmethod
    def from_storage(cls, source_type: SourceType, raw: dict[str, Any] | None) -> SourceConfigOut:
        raw = raw or {}
        retention = {
            "keep_latest_only": bool(raw.get("keep_latest_only", False)),
            "retention_minutes": int(raw.get("retention_minutes") or 0),
        }
        if source_type == SourceType.API:
            try:
                auto_pull_minutes = int(raw.get("auto_pull_minutes") or 15)
            except (TypeError, ValueError):
                auto_pull_minutes = 15
            try:
                stream_interval = int(raw.get("stream_interval_seconds") or 1)
            except (TypeError, ValueError):
                stream_interval = 1
            try:
                stream_window = int(raw.get("stream_window_minutes") or 15)
            except (TypeError, ValueError):
                stream_window = 15
            if "stream_enabled" in raw:
                stream_enabled = bool(raw.get("stream_enabled"))
            else:
                # Datasets created before streaming existed: fall back to
                # the minute auto-pull flag (default on).
                stream_enabled = bool(raw.get("auto_pull_enabled", True))
            return cls(
                endpoint_url=raw.get("endpoint_url"),
                format=raw.get("format") or "auto",
                auth_header=raw.get("auth_header"),
                auth_configured=bool(raw.get("auth_token")),
                # Datasets created before the timer existed stream by default.
                auto_pull_enabled=bool(raw.get("auto_pull_enabled", True)),
                auto_pull_minutes=min(max(auto_pull_minutes, 1), 15),
                stream_enabled=stream_enabled,
                stream_interval_seconds=min(max(stream_interval, 1), 60),
                stream_window_minutes=min(max(stream_window, 1), 15),
                **retention,
            )
        if source_type == SourceType.S3:
            return cls(
                bucket=raw.get("bucket"),
                prefix=raw.get("prefix") or "",
                region=raw.get("region") or "",
                **retention,
            )
        return cls(**retention)


class DatasetRegister(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    source_type: SourceType = SourceType.UPLOAD
    source_config: SourceConfigIn = Field(default_factory=SourceConfigIn)
    sla_interval_minutes: int = Field(default=60, ge=1, le=525_600)
    rule_config: RuleConfig = Field(default_factory=RuleConfig)

    @field_validator("name")
    @classmethod
    def _clean_name(cls, value: str) -> str:
        name = value.strip()
        if not name:
            raise ValueError("dataset name cannot be empty")
        return name

    @model_validator(mode="after")
    def _validate_source(self) -> DatasetRegister:
        self.source_config.validate_for(self.source_type)
        return self


class DatasetUpdate(BaseModel):
    """Partial update of dataset settings, rules, or source configuration."""

    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=120)
    sla_interval_minutes: int | None = Field(default=None, ge=1, le=525_600)
    rule_config: RuleConfig | None = None
    source_config: SourceConfigIn | None = None

    @field_validator("name")
    @classmethod
    def _clean_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        name = value.strip()
        if not name:
            raise ValueError("dataset name cannot be empty")
        return name


class DatasetOut(BaseModel):
    id: str
    name: str
    source_type: SourceType
    source_config: SourceConfigOut
    sla_interval_minutes: int
    rule_config: RuleConfig
    last_ingested_at: datetime | None
    is_sla_breached: bool
    created_at: datetime
    latest_run_status: RunStatus | None = None
    last_run_at: datetime | None = None
    latest_checks: list[CheckOutcome] = Field(default_factory=list)


class RunOut(BaseModel):
    id: str
    dataset_id: str
    dataset_name: str
    source_type: SourceType
    status: RunStatus
    total_rows: int
    valid_rows: int
    invalid_rows: int
    execution_ms: float
    quarantined_rows: int = 0
    quarantine_truncated: bool = False
    failure_summary: dict[str, int] = Field(default_factory=dict)
    checks: list[CheckOutcome] = Field(default_factory=list)
    created_at: datetime


class RunPage(BaseModel):
    items: list[RunOut]
    total: int
    limit: int
    offset: int


class IngestResult(RunOut):
    idempotency_key: str | None = None
    idempotent_replay: bool = False


class CheckMetric(BaseModel):
    key: str
    name: str
    passed: int = 0
    warned: int = 0
    blocked: int = 0
    no_runs: int = 0


class DatasetSLA(BaseModel):
    id: str
    name: str
    source_type: SourceType
    sla_interval_minutes: int
    last_ingested_at: datetime | None
    is_sla_breached: bool
    latest_run_status: RunStatus | None
    breached: bool


class SLAStatusOut(BaseModel):
    compliance_pct: float
    total_datasets: int
    compliant_datasets: int
    active_breaches: int
    unresolved_alerts: int
    total_runs: int
    blocked_runs: int
    check_metrics: dict[str, CheckMetric]
    datasets: list[DatasetSLA]
    generated_at: datetime
    cache_ttl_seconds: int


class DatasetDetailOut(DatasetOut):
    trigger_token: str | None = None
    latest_run: RunOut | None = None
    run_count: int = 0
    passed_runs: int = 0
    warned_runs: int = 0
    blocked_runs: int = 0
    quarantine_count: int = 0
    open_alert_count: int = 0
    healthy: bool = True
    breached: bool = False


class TopValueOut(BaseModel):
    value: str
    count: int


class ColumnProfileOut(BaseModel):
    """Full-scan profile of one column from the latest run."""

    name: str
    inferred_type: str = "string"
    dominant_type_share_pct: float | None = None
    null_count: int = 0
    null_pct: float = 0.0
    distinct_count: int = 0
    min_value: float | None = None
    max_value: float | None = None
    max_length: int | None = None
    sample_values: list[str] = Field(default_factory=list)
    top_values: list[TopValueOut] = Field(default_factory=list)


class LiveSnapshotOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    run_id: str
    status: RunStatus
    total_rows: int
    valid_rows: int
    invalid_rows: int
    columns: list[str] = Field(default_factory=list)
    rows: list[dict[str, Any]] = Field(default_factory=list)
    column_profile: list[ColumnProfileOut] = Field(default_factory=list)
    created_at: datetime

    @field_validator("columns", "rows", "column_profile", mode="before")
    @classmethod
    def _none_to_empty_list(cls, value: Any) -> Any:
        return value if value is not None else []


class LiveTrackingOut(BaseModel):
    dataset_id: str
    source_type: SourceType
    latest: LiveSnapshotOut | None = None
    pulls: list[RunOut] = Field(default_factory=list)
    keep_latest_only: bool = False
    retention_minutes: int = 0
    generated_at: datetime


class LiveStreamPointOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    run_id: str | None = None
    captured_at: datetime
    row: dict[str, Any] = Field(default_factory=dict)


class LiveStreamOut(BaseModel):
    """Rolling live-stream window (points inside the configured window)."""

    dataset_id: str
    source_type: SourceType
    stream_enabled: bool = False
    interval_seconds: int = 0
    window_minutes: int = 0
    tag: str = ""
    window_start: datetime
    generated_at: datetime
    total_points: int = 0
    latest_captured_at: datetime | None = None
    latest_quality_status: RunStatus | None = None
    columns: list[str] = Field(default_factory=list)
    points: list[LiveStreamPointOut] = Field(default_factory=list)


class RunDataOut(BaseModel):
    """Actual rows + column profile stored for one run (for run details)."""

    run_id: str
    dataset_id: str
    source: str = "unavailable"  # stream | snapshot | unavailable
    captured_at: datetime | None = None
    columns: list[str] = Field(default_factory=list)
    rows: list[dict[str, Any]] = Field(default_factory=list)
    profile: list[ColumnProfileOut] = Field(default_factory=list)


class QuarantineRowOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    run_id: str
    dataset_id: str
    row_number: int
    raw_data: dict[str, Any]
    failure_reason: str
    replayed: bool
    run_status: RunStatus | None = None
    run_created_at: datetime | None = None


class QuarantinePage(BaseModel):
    items: list[QuarantineRowOut]
    total: int
    limit: int
    offset: int


class ReplayAllOut(BaseModel):
    dataset_id: str
    run_id: str | None = None
    replayed_count: int = 0


class AlertOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    dataset_id: str
    dataset_name: str | None = None
    alert_type: AlertType
    message: str
    resolved: bool
    created_at: datetime


class HealthOut(BaseModel):
    status: str
    database: str
    cache: str
    environment: str
    version: str
    cache_hits: int = 0
    cache_misses: int = 0
    cache_hit_rate_pct: float = 0.0
    cache_avg_hit_latency_ms: float = 0.0
    cache_last_hit_latency_ms: float = 0.0


class ContractGenerateRequest(BaseModel):
    description: str = Field(min_length=5, max_length=2_000)


class ContractGenerateResponse(BaseModel):
    rule_config: RuleConfig
    source: str
    explanation: str


class ToolCallOut(BaseModel):
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    summary: str


class ByokProviderOut(BaseModel):
    id: str
    label: str
    base_url: str
    default_model: str
    models: list[str] = Field(default_factory=list)


class ByokStatusOut(BaseModel):
    """Masked BYOK status — never includes the API key itself."""

    configured: bool = False
    source: str = "none"  # byok | env | none
    provider: str = "groq"
    model: str = ""
    base_url: str = ""
    key_last4: str | None = None
    providers: list[ByokProviderOut] = Field(default_factory=list)


class ByokUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    provider: str = Field(min_length=1, max_length=24)
    model: str | None = Field(default=None, max_length=120)
    base_url: str | None = Field(default=None, max_length=512)
    api_key: str | None = Field(default=None, max_length=4096)
    clear_key: bool = False

    @field_validator("base_url", mode="before")
    @classmethod
    def _blank_base_url_to_none(cls, value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("base_url")
    @classmethod
    def _valid_base_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("base_url must be a valid http:// or https:// URL")
        return value


class ByokTestOut(BaseModel):
    ok: bool
    provider: str
    model: str
    latency_ms: int
    message: str


class ChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=4_000)
    dataset_id: str | None = Field(default=None, max_length=36)


class ChatResponse(BaseModel):
    answer: str
    tools_used: list[ToolCallOut] = Field(default_factory=list)
    source: str
