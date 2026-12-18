"""SQLAlchemy 2.0 async models, portable across SQLite and PostgreSQL.

JSON columns use SQLAlchemy's generic ``JSON`` type with a PostgreSQL
``JSONB`` variant. Primary keys are application-generated UUID strings, so
both databases behave identically and IDs are safe to expose in APIs.
"""

from __future__ import annotations

import enum
import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Text,
    UniqueConstraint,
    false,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utcnow() -> datetime:
    """Timezone-aware UTC timestamp (SQLite stores it without the offset)."""
    return datetime.now(UTC)


def new_uuid() -> str:
    return str(uuid.uuid4())


class SourceType(enum.StrEnum):
    UPLOAD = "upload"
    API = "api"
    S3 = "s3"


class RunStatus(enum.StrEnum):
    PASSED = "PASSED"
    WARNED = "WARNED"
    BLOCKED = "BLOCKED"


class AlertType(enum.StrEnum):
    FRESHNESS_BREACH = "FRESHNESS_BREACH"
    QUALITY_FAIL = "QUALITY_FAIL"


NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


def _json_type():
    """Portable JSON: JSONB on PostgreSQL, JSON elsewhere."""
    return JSON().with_variant(JSONB(), "postgresql")


def _enum_type(enum_cls: type[enum.Enum], length: int = 24) -> Enum:
    """VARCHAR-backed enum, avoiding PostgreSQL native ENUM migrations."""
    return Enum(
        enum_cls,
        native_enum=False,
        values_callable=lambda members: [member.value for member in members],
        length=length,
        validate_strings=True,
    )


class User(Base):
    __tablename__ = "users"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_uuid)
    email: Mapped[str] = mapped_column(String(320), unique=True, index=True, nullable=False)
    hashed_password: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )
    # BYOK LLM settings (per-user; API key stored Fernet-encrypted).
    llm_provider: Mapped[str | None] = mapped_column(String(24), nullable=True)
    llm_model: Mapped[str | None] = mapped_column(String(120), nullable=True)
    llm_base_url: Mapped[str | None] = mapped_column(String(512), nullable=True)
    llm_api_key_encrypted: Mapped[str | None] = mapped_column(Text, nullable=True)

    datasets: Mapped[list[Dataset]] = relationship(
        back_populates="owner", cascade="all, delete-orphan", passive_deletes=True
    )


class Dataset(Base):
    __tablename__ = "datasets"
    __table_args__ = (
        UniqueConstraint("owner_id", "name", name="uq_datasets_owner_name"),
        Index("ix_datasets_owner_created", "owner_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_uuid)
    owner_id: Mapped[str] = mapped_column(
        ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    source_type: Mapped[SourceType] = mapped_column(
        _enum_type(SourceType, 12), nullable=False, default=SourceType.UPLOAD
    )
    source_config: Mapped[dict[str, Any]] = mapped_column(
        _json_type(), nullable=False, default=dict
    )
    trigger_token: Mapped[str | None] = mapped_column(String(64), nullable=True)
    sla_interval_minutes: Mapped[int] = mapped_column(Integer, nullable=False, default=60)
    rule_config: Mapped[dict[str, Any]] = mapped_column(
        _json_type(), nullable=False, default=dict
    )
    last_ingested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    is_sla_breached: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=false()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )

    owner: Mapped[User] = relationship(back_populates="datasets")
    runs: Mapped[list[IngestionRun]] = relationship(
        back_populates="dataset",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    quarantine_rows: Mapped[list[QuarantineRow]] = relationship(
        back_populates="dataset",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    alerts: Mapped[list[SlaAlert]] = relationship(
        back_populates="dataset",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    live_snapshots: Mapped[list[LiveSnapshot]] = relationship(
        back_populates="dataset",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    stream_points: Mapped[list[LiveStreamPoint]] = relationship(
        back_populates="dataset",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class IngestionRun(Base):
    __tablename__ = "ingestion_runs"
    __table_args__ = (
        Index("ix_runs_dataset_created", "dataset_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_uuid)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"), nullable=False, index=True
    )
    idempotency_key: Mapped[str | None] = mapped_column(
        String(255), unique=True, nullable=True
    )
    status: Mapped[RunStatus] = mapped_column(_enum_type(RunStatus, 16), nullable=False)
    source_type: Mapped[SourceType] = mapped_column(
        _enum_type(SourceType, 12), nullable=False, default=SourceType.UPLOAD
    )
    total_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    valid_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    invalid_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    execution_ms: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)
    check_results: Mapped[list[dict[str, Any]]] = mapped_column(
        _json_type(), nullable=False, default=list
    )
    failure_summary: Mapped[dict[str, int]] = mapped_column(
        _json_type(), nullable=False, default=dict
    )
    quarantined_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    quarantine_truncated: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=false()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False, index=True
    )

    dataset: Mapped[Dataset] = relationship(back_populates="runs")
    quarantine_rows: Mapped[list[QuarantineRow]] = relationship(
        back_populates="run", cascade="all, delete-orphan", passive_deletes=True
    )


class QuarantineRow(Base):
    __tablename__ = "quarantine_rows"
    __table_args__ = (
        Index("ix_quarantine_dataset_run", "dataset_id", "run_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_uuid)
    run_id: Mapped[str] = mapped_column(
        ForeignKey("ingestion_runs.id", ondelete="CASCADE"), nullable=False, index=True
    )
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"), nullable=False, index=True
    )
    row_number: Mapped[int] = mapped_column(Integer, nullable=False)
    raw_data: Mapped[dict[str, Any]] = mapped_column(_json_type(), nullable=False, default=dict)
    failure_reason: Mapped[str] = mapped_column(Text, nullable=False)
    replayed: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=false()
    )

    run: Mapped[IngestionRun] = relationship(back_populates="quarantine_rows")
    dataset: Mapped[Dataset] = relationship(back_populates="quarantine_rows")


class LiveSnapshot(Base):
    """Latest sampled rows from a run, powering the live tracking panel."""

    __tablename__ = "live_snapshots"
    __table_args__ = (
        Index("ix_live_snapshots_dataset_created", "dataset_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_uuid)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"), nullable=False, index=True
    )
    run_id: Mapped[str] = mapped_column(
        ForeignKey("ingestion_runs.id", ondelete="CASCADE"), nullable=False, index=True
    )
    status: Mapped[RunStatus] = mapped_column(_enum_type(RunStatus, 16), nullable=False)
    total_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    valid_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    invalid_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    columns: Mapped[list[str]] = mapped_column(_json_type(), nullable=False, default=list)
    rows: Mapped[list[dict[str, Any]]] = mapped_column(
        _json_type(), nullable=False, default=list
    )
    # Full-scan per-column profile (type, nulls, distinct, range, top values)
    # computed by the validator; powers the Data Quality overview.
    column_profile: Mapped[list[dict[str, Any]]] = mapped_column(
        _json_type(), nullable=False, default=list
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False, index=True
    )

    dataset: Mapped[Dataset] = relationship(back_populates="live_snapshots")


class LiveStreamPoint(Base):
    """One streamed row in a dataset's rolling live window (e.g. last 15 min).

    Points are appended by the live scheduler when a fetch returns changed
    data; points older than the dataset's stream window are deleted (with
    their linked runs) as newer points arrive.
    """

    __tablename__ = "live_stream_points"
    __table_args__ = (
        Index("ix_stream_points_dataset_captured", "dataset_id", "captured_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_uuid)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"), nullable=False, index=True
    )
    run_id: Mapped[str | None] = mapped_column(
        ForeignKey("ingestion_runs.id", ondelete="CASCADE"), nullable=True, index=True
    )
    captured_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    row_index: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    row: Mapped[dict[str, Any]] = mapped_column(_json_type(), nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False
    )

    dataset: Mapped[Dataset] = relationship(back_populates="stream_points")


class SlaAlert(Base):
    __tablename__ = "sla_alerts"
    __table_args__ = (
        Index("ix_alerts_dataset_created", "dataset_id", "created_at"),
        Index("ix_alerts_resolved_created", "resolved", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_uuid)
    dataset_id: Mapped[str] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"), nullable=False, index=True
    )
    alert_type: Mapped[AlertType] = mapped_column(
        _enum_type(AlertType, 24), nullable=False
    )
    message: Mapped[str] = mapped_column(Text, nullable=False)
    resolved: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=false()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, nullable=False, index=True
    )

    dataset: Mapped[Dataset] = relationship(back_populates="alerts")
