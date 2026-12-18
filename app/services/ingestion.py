"""Persist validation outcomes, quarantine rows, alerts, and run metadata."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import delete, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.db import (
    AlertType,
    Dataset,
    IngestionRun,
    LiveSnapshot,
    QuarantineRow,
    RunStatus,
    SlaAlert,
    SourceType,
)
from app.schemas.contracts import CheckOutcome, IngestResult, RunOut
from app.services.validator import ValidationResult

LIVE_SNAPSHOT_HISTORY = 30


def scope_idempotency_key(user_id: str, dataset_id: str, client_key: str) -> str:
    """Namespace client keys by user+dataset and hash them for fixed length."""
    raw = f"{user_id}:{dataset_id}:{client_key}".encode()
    return hashlib.sha256(raw).hexdigest()


def sla_cache_key(user_id: str) -> str:
    return f"sla:status:{user_id}"


def checks_from_json(raw: Any) -> list[CheckOutcome]:
    """Best-effort conversion of stored check results back into contracts."""
    if not isinstance(raw, list):
        return []
    checks: list[CheckOutcome] = []
    for item in raw:
        try:
            checks.append(CheckOutcome.model_validate(item))
        except Exception:
            continue
    return checks


def _failure_message(dataset: Dataset, result: ValidationResult) -> str:
    top = [
        f"{label} ({count} row{'s' if count != 1 else ''})"
        for label, count in result.failure_summary.items()
        if count > 0
    ][:4]
    detail = "; ".join(top)
    if result.missing_columns:
        detail = f"required column(s) missing: {', '.join(result.missing_columns)}" + (
            f"; {detail}" if detail else ""
        )
    prefix = (
        f"Quality run {result.status.value}: "
        f"{result.invalid_rows}/{result.total_rows} row(s) failed"
    )
    if result.status == RunStatus.WARNED:
        prefix += " — allowed through with a non-blocking warning"
    check_text = ", ".join(
        f"{check.name} {check.status.value}" for check in result.checks
    )
    suffix = f" ({check_text})" if check_text else ""
    return f"{prefix}{': ' + detail if detail else ''}{suffix}"


def run_to_out(run: IngestionRun, dataset_name: str) -> RunOut:
    return RunOut(
        id=run.id,
        dataset_id=run.dataset_id,
        dataset_name=dataset_name,
        source_type=run.source_type,
        status=run.status,
        total_rows=run.total_rows,
        valid_rows=run.valid_rows,
        invalid_rows=run.invalid_rows,
        execution_ms=run.execution_ms,
        quarantined_rows=run.quarantined_rows,
        quarantine_truncated=run.quarantine_truncated,
        failure_summary=run.failure_summary or {},
        checks=checks_from_json(run.check_results),
        created_at=run.created_at,
    )


def ingest_result_from_run(
    run: IngestionRun,
    dataset: Dataset,
    *,
    client_key: str | None,
    replay: bool,
) -> IngestResult:
    out = run_to_out(run, dataset.name)
    return IngestResult(
        **out.model_dump(),
        idempotency_key=client_key,
        idempotent_replay=replay,
    )


async def persist_validation_result(
    db: AsyncSession,
    dataset: Dataset,
    result: ValidationResult,
    *,
    idempotency_key: str | None = None,
    client_key: str | None = None,
    source_type: SourceType = SourceType.UPLOAD,
    now: datetime | None = None,
    commit: bool = True,
    replace_previous: bool = False,
    create_quality_alert: bool = True,
    ignore_retention_policies: bool = False,
) -> IngestResult:
    """Insert a run + quarantine + alert atomically, then refresh dataset SLA state."""
    now = now or datetime.now(UTC)
    run = IngestionRun(
        dataset_id=dataset.id,
        idempotency_key=idempotency_key,
        status=result.status,
        source_type=source_type,
        total_rows=result.total_rows,
        valid_rows=result.valid_rows,
        invalid_rows=result.invalid_rows,
        execution_ms=result.execution_ms,
        check_results=[check.model_dump(mode="json") for check in result.checks],
        failure_summary=dict(result.failure_summary),
        quarantined_rows=len(result.quarantine_rows),
        quarantine_truncated=result.quarantine_truncated,
        created_at=now,
    )
    db.add(run)
    await db.flush()  # materialize the UUID before quarantine FKs

    for sample in result.quarantine_rows:
        db.add(
            QuarantineRow(
                run_id=run.id,
                dataset_id=dataset.id,
                row_number=sample.row_number,
                raw_data=sample.raw_data,
                failure_reason=sample.failure_reason,
            )
        )

    db.add(
        LiveSnapshot(
            dataset_id=dataset.id,
            run_id=run.id,
            status=result.status,
            total_rows=result.total_rows,
            valid_rows=result.valid_rows,
            invalid_rows=result.invalid_rows,
            columns=list(result.columns),
            rows=list(result.sample_rows),
            column_profile=list(result.column_profile),
            created_at=now,
        )
    )

    if create_quality_alert and result.status in {RunStatus.BLOCKED, RunStatus.WARNED}:
        db.add(
            SlaAlert(
                dataset_id=dataset.id,
                alert_type=AlertType.QUALITY_FAIL,
                message=_failure_message(dataset, result),
                created_at=now,
            )
        )

    dataset.last_ingested_at = now
    dataset.is_sla_breached = False
    # A fresh file clears any open freshness alert, but not quality alerts.
    await db.execute(
        update(SlaAlert)
        .where(
            SlaAlert.dataset_id == dataset.id,
            SlaAlert.alert_type == AlertType.FRESHNESS_BREACH,
            SlaAlert.resolved.is_(False),
        )
        .values(resolved=True)
    )
    await db.flush()
    await apply_retention(
        db,
        dataset,
        now=now,
        keep_run_id=run.id,
        force_keep_latest=replace_previous,
        ignore_policies=ignore_retention_policies,
    )
    if commit:
        await db.commit()
    else:
        await db.flush()

    return ingest_result_from_run(
        run, dataset, client_key=client_key, replay=False
    )


async def apply_retention(
    db: AsyncSession,
    dataset: Dataset,
    *,
    now: datetime | None = None,
    keep_run_id: str | None = None,
    commit: bool = False,
    force_keep_latest: bool = False,
    ignore_policies: bool = False,
) -> dict[str, int]:
    """Delete previous runs, snapshots, quarantine rows, and alerts.

    Two independent policies come from ``source_config``:
    - ``keep_latest_only``: after a new ingestion only the retained run stays.
    - ``retention_minutes`` (> 0): anything older than the window is deleted.

    Snapshot history is also capped at ``LIVE_SNAPSHOT_HISTORY`` rows per
    dataset so the live tracking table cannot grow without bound.
    """
    config = dict(dataset.source_config or {})
    # Streaming stores are governed by the rolling stream window, not by
    # keep-latest/time retention (which would delete in-window points).
    keep_latest = force_keep_latest or (
        bool(config.get("keep_latest_only", False)) and not ignore_policies
    )
    retention_minutes = 0 if ignore_policies else int(config.get("retention_minutes") or 0)
    now = now or datetime.now(UTC)
    deleted = {"runs": 0, "snapshots": 0, "alerts": 0, "quarantine": 0}

    keep_created_at: datetime | None = None
    if keep_latest:
        if keep_run_id is not None:
            keep_created_at = (
                await db.execute(
                    select(IngestionRun.created_at).where(IngestionRun.id == keep_run_id)
                )
            ).scalar_one_or_none()
        else:
            latest_row = (
                await db.execute(
                    select(IngestionRun.id, IngestionRun.created_at)
                    .where(IngestionRun.dataset_id == dataset.id)
                    .order_by(IngestionRun.created_at.desc(), IngestionRun.id.desc())
                    .limit(1)
                )
            ).first()
            if latest_row is not None:
                keep_run_id, keep_created_at = latest_row

    cutoff = (
        now - timedelta(minutes=retention_minutes) if retention_minutes > 0 else None
    )

    run_conditions = []
    if keep_latest and keep_run_id is not None:
        run_conditions.append(IngestionRun.id != keep_run_id)
    if cutoff is not None:
        run_conditions.append(IngestionRun.created_at < cutoff)
    if run_conditions:
        old_run_ids = (
            await db.execute(
                select(IngestionRun.id).where(
                    IngestionRun.dataset_id == dataset.id, or_(*run_conditions)
                )
            )
        ).scalars().all()
        if old_run_ids:
            quarantine_result = await db.execute(
                delete(QuarantineRow).where(QuarantineRow.run_id.in_(old_run_ids))
            )
            deleted["quarantine"] += quarantine_result.rowcount or 0
            snapshot_result = await db.execute(
                delete(LiveSnapshot).where(LiveSnapshot.run_id.in_(old_run_ids))
            )
            deleted["snapshots"] += snapshot_result.rowcount or 0
            run_result = await db.execute(
                delete(IngestionRun).where(IngestionRun.id.in_(old_run_ids))
            )
            deleted["runs"] += run_result.rowcount or 0

    alert_conditions = []
    if keep_latest and keep_created_at is not None:
        alert_conditions.append(SlaAlert.created_at < keep_created_at)
    if cutoff is not None:
        alert_conditions.append(SlaAlert.created_at < cutoff)
    if alert_conditions:
        alert_result = await db.execute(
            delete(SlaAlert).where(
                SlaAlert.dataset_id == dataset.id, or_(*alert_conditions)
            )
        )
        deleted["alerts"] += alert_result.rowcount or 0

    newest_snapshot_ids = (
        await db.execute(
            select(LiveSnapshot.id)
            .where(LiveSnapshot.dataset_id == dataset.id)
            .order_by(LiveSnapshot.created_at.desc(), LiveSnapshot.id.desc())
            .limit(LIVE_SNAPSHOT_HISTORY)
        )
    ).scalars().all()
    if newest_snapshot_ids:
        prune_result = await db.execute(
            delete(LiveSnapshot).where(
                LiveSnapshot.dataset_id == dataset.id,
                LiveSnapshot.id.not_in(newest_snapshot_ids),
            )
        )
        deleted["snapshots"] += prune_result.rowcount or 0

    if commit:
        await db.commit()
    else:
        await db.flush()
    return deleted


async def apply_retention_for_all(
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, int]:
    """Apply time-based retention to every dataset (called by the heartbeat)."""
    if session_factory is None:
        from app.core.database import AsyncSessionLocal

        session_factory = AsyncSessionLocal
    now = now or datetime.now(UTC)
    totals = {"runs": 0, "snapshots": 0, "alerts": 0, "quarantine": 0}
    async with session_factory() as db:
        datasets = (await db.execute(select(Dataset))).scalars().all()
        for dataset in datasets:
            counts = await apply_retention(db, dataset, now=now)
            for key, value in counts.items():
                totals[key] += value
        await db.commit()
    return totals


async def find_run_by_idempotency(
    db: AsyncSession,
    dataset: Dataset,
    scoped_key: str,
    *,
    client_key: str | None,
) -> IngestResult | None:
    """Rebuild a prior response from the DB after a cache miss/restart."""
    existing = (
        await db.execute(
            select(IngestionRun).where(IngestionRun.idempotency_key == scoped_key)
        )
    ).scalar_one_or_none()
    if existing is None or existing.dataset_id != dataset.id:
        return None
    return ingest_result_from_run(existing, dataset, client_key=client_key, replay=True)


@dataclass(slots=True)
class LatestRunInfo:
    id: str
    status: RunStatus
    created_at: datetime
    checks: list[CheckOutcome]


async def latest_run_info(
    db: AsyncSession, dataset_ids: list[str]
) -> dict[str, LatestRunInfo]:
    """Latest run status/timestamp/checks per dataset using one window query."""
    if not dataset_ids:
        return {}
    ranked = (
        select(
            IngestionRun.id,
            IngestionRun.dataset_id,
            IngestionRun.status,
            IngestionRun.created_at,
            IngestionRun.check_results,
            func.row_number()
            .over(
                partition_by=IngestionRun.dataset_id,
                order_by=(IngestionRun.created_at.desc(), IngestionRun.id.desc()),
            )
            .label("rank"),
        )
        .where(IngestionRun.dataset_id.in_(dataset_ids))
        .subquery()
    )
    rows = (
        await db.execute(
            select(
                ranked.c.dataset_id,
                ranked.c.id,
                ranked.c.status,
                ranked.c.created_at,
                ranked.c.check_results,
            ).where(ranked.c.rank == 1)
        )
    ).all()
    return {
        row.dataset_id: LatestRunInfo(
            id=row.id,
            status=row.status,
            created_at=row.created_at,
            checks=checks_from_json(row.check_results),
        )
        for row in rows
    }


def ingest_result_payload(result: IngestResult) -> dict[str, Any]:
    """JSON-ready payload stored for idempotent replays."""
    return result.model_dump(mode="json")
