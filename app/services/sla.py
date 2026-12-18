"""SLA snapshot computation shared by the REST endpoint and AI tools."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.db import Dataset, IngestionRun, RunStatus, SlaAlert
from app.schemas.contracts import (
    CheckMetric,
    DatasetSLA,
    SLAStatusOut,
)
from app.services.ingestion import latest_run_info
from app.services.validator import CHECK_DEFINITIONS


def _pct(compliant: int, total: int) -> float:
    return round((compliant / total) * 100, 2) if total else 100.0


async def compute_sla_snapshot(
    db: AsyncSession,
    user_id: str,
    *,
    cache_ttl_seconds: int = 30,
    dataset_id: str | None = None,
) -> SLAStatusOut:
    """Compute compliance, breaches, and per-check metrics for one user.

    When ``dataset_id`` is given the snapshot is scoped to that dataset
    (used by the per-dataset Copilot); ownership is enforced by the caller.
    """
    dataset_stmt = select(Dataset).where(Dataset.owner_id == user_id)
    if dataset_id is not None:
        dataset_stmt = dataset_stmt.where(Dataset.id == dataset_id)
    datasets = (
        await db.execute(
            dataset_stmt.order_by(Dataset.created_at.desc(), Dataset.name.asc())
        )
    ).scalars().all()
    dataset_ids = [dataset.id for dataset in datasets]

    latest = await latest_run_info(db, dataset_ids)

    run_counts: dict[str, dict[RunStatus, int]] = {}
    if dataset_ids:
        rows = (
            await db.execute(
                select(
                    IngestionRun.dataset_id,
                    IngestionRun.status,
                    func.count(IngestionRun.id).label("count"),
                )
                .where(IngestionRun.dataset_id.in_(dataset_ids))
                .group_by(IngestionRun.dataset_id, IngestionRun.status)
            )
        ).all()
        for row in rows:
            run_counts.setdefault(row.dataset_id, {})[row.status] = int(row.count)

    alerts_stmt = (
        select(func.count(SlaAlert.id))
        .join(Dataset, SlaAlert.dataset_id == Dataset.id)
        .where(Dataset.owner_id == user_id, SlaAlert.resolved.is_(False))
    )
    if dataset_id is not None:
        alerts_stmt = alerts_stmt.where(SlaAlert.dataset_id == dataset_id)
    unresolved_alerts = int(
        (await db.execute(alerts_stmt)).scalar_one() or 0
    )

    check_metrics: dict[str, CheckMetric] = {
        key: CheckMetric(key=key, name=name)
        for key, name, _description in CHECK_DEFINITIONS
    }
    dataset_items: list[DatasetSLA] = []
    compliant_total = 0
    breached_total = 0
    total_runs = 0
    blocked_runs = 0

    for dataset in datasets:
        latest_info = latest.get(dataset.id)
        latest_status = latest_info.status if latest_info else None
        breached = bool(dataset.is_sla_breached) or latest_status == RunStatus.BLOCKED
        if breached:
            breached_total += 1
        else:
            compliant_total += 1

        checks_by_key = (
            {check.key: check for check in latest_info.checks}
            if latest_info is not None
            else {}
        )
        for key, metric in check_metrics.items():
            check = checks_by_key.get(key)
            if check is None:
                metric.no_runs += 1
            elif check.status == RunStatus.PASSED:
                metric.passed += 1
            elif check.status == RunStatus.WARNED:
                metric.warned += 1
            else:
                metric.blocked += 1

        counts = run_counts.get(dataset.id, {})
        passed = counts.get(RunStatus.PASSED, 0)
        warned = counts.get(RunStatus.WARNED, 0)
        blocked = counts.get(RunStatus.BLOCKED, 0)
        dataset_runs = passed + warned + blocked
        total_runs += dataset_runs
        blocked_runs += blocked

        dataset_items.append(
            DatasetSLA(
                id=dataset.id,
                name=dataset.name,
                source_type=dataset.source_type,
                sla_interval_minutes=dataset.sla_interval_minutes,
                last_ingested_at=dataset.last_ingested_at,
                is_sla_breached=bool(dataset.is_sla_breached),
                latest_run_status=latest_status,
                breached=breached,
            )
        )

    total_datasets = len(datasets)
    return SLAStatusOut(
        compliance_pct=_pct(compliant_total, total_datasets),
        total_datasets=total_datasets,
        compliant_datasets=compliant_total,
        active_breaches=breached_total,
        unresolved_alerts=unresolved_alerts,
        total_runs=total_runs,
        blocked_runs=blocked_runs,
        check_metrics=check_metrics,
        datasets=dataset_items,
        generated_at=datetime.now(UTC),
        cache_ttl_seconds=cache_ttl_seconds,
    )


def snapshot_to_json(snapshot: SLAStatusOut) -> dict[str, Any]:
    return snapshot.model_dump(mode="json")
