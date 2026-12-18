"""State-tracked SLA freshness heartbeat.

A background task checks every 60 seconds (configurable) for datasets whose
last ingestion is older than their SLA interval. The transition to
``is_sla_breached=True`` is an atomic conditional UPDATE, so only one worker
creates an alert even when several app instances run concurrently.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.database import AsyncSessionLocal
from app.models.db import AlertType, Dataset, SlaAlert
from app.services.ingestion import apply_retention_for_all

logger = logging.getLogger(__name__)


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


async def _send_webhook(url: str, message: str, dataset: Dataset) -> None:
    payload = {
        "text": f"[DataGuard] {message}",
        "content": f"[DataGuard] {message}",
        "dataset": dataset.name,
        "source_type": dataset.source_type.value,
    }
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.post(url, json=payload)
            response.raise_for_status()
    except Exception as exc:  # pragma: no cover - network dependent
        logger.warning("SLA webhook failed for %s: %s", dataset.name, exc)


async def check_sla_breaches(
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    *,
    settings: Settings | None = None,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """Flip expired datasets to breached and create one alert per transition."""
    settings = settings or get_settings()
    factory = session_factory or AsyncSessionLocal
    now = _as_utc(now or datetime.now(UTC))
    breached: list[dict[str, Any]] = []

    async with factory() as db:
        datasets = (
            await db.execute(
                select(Dataset).where(
                    Dataset.is_sla_breached.is_(False),
                    Dataset.last_ingested_at.is_not(None),
                )
            )
        ).scalars().all()

        for dataset in datasets:
            last_seen = _as_utc(dataset.last_ingested_at)
            deadline = last_seen + timedelta(minutes=dataset.sla_interval_minutes)
            if now <= deadline:
                continue

            transition = await db.execute(
                update(Dataset)
                .where(Dataset.id == dataset.id, Dataset.is_sla_breached.is_(False))
                .values(is_sla_breached=True)
            )
            if transition.rowcount != 1:
                continue  # another worker won the transition

            age_minutes = int((now - last_seen).total_seconds() // 60)
            message = (
                f"Freshness SLA breached for {dataset.name} "
                f"({dataset.source_type.value} source): "
                f"last ingestion {age_minutes} min ago; interval is "
                f"{dataset.sla_interval_minutes} min."
            )
            alert = SlaAlert(
                dataset_id=dataset.id,
                alert_type=AlertType.FRESHNESS_BREACH,
                message=message,
                created_at=now,
            )
            db.add(alert)
            breached.append(
                {
                    "dataset_id": dataset.id,
                    "dataset_name": dataset.name,
                    "message": message,
                }
            )
        await db.commit()

    if settings.webhook_url and breached:
        async with factory() as db:
            for item in breached:
                dataset = await db.get(Dataset, item["dataset_id"])
                if dataset is not None:
                    await _send_webhook(settings.webhook_url, item["message"], dataset)
    return breached


async def sla_heartbeat_loop(
    stop_event: asyncio.Event,
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    settings: Settings | None = None,
) -> None:
    """Run the check immediately, then sleep until stopped."""
    settings = settings or get_settings()
    while not stop_event.is_set():
        try:
            await check_sla_breaches(session_factory, settings=settings)
        except Exception:  # pragma: no cover - keep the worker alive
            logger.exception("SLA heartbeat failed; will retry")
        try:
            await apply_retention_for_all(session_factory)
        except Exception:  # pragma: no cover - keep the worker alive
            logger.exception("Retention sweep failed; will retry")
        try:
            await asyncio.wait_for(
                stop_event.wait(), timeout=settings.sla_heartbeat_seconds
            )
        except TimeoutError:
            continue
