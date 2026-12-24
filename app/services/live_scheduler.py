"""Automatic Live data API streaming.

Streaming (default when ``stream_enabled``): fetch the endpoint every
``stream_interval_seconds`` (default 1s). When the payload changed, the
rows are validated, stored as stream points timestamped at capture time,
and kept in a rolling window (``stream_window_minutes``, default/maximum
15 — tagged "Last 15 min" in the UI). Points older than the window are
deleted together with their linked runs/snapshots/quarantine rows as new
points arrive. Unchanged payloads are deduplicated by content hash, so
static endpoints do not write on every tick.

An explicit ``stream_enabled=false`` is a master stop: no automatic
pulling at all. Manual "Pull now" remains available at any time and
keeps history unless ``keep_latest_only`` is set.

The scheduler sleeps until the next stream tick (or
``LIVE_PULL_TICK_SECONDS`` when no dataset is streaming). Failed fetches
back off briefly instead of hammering the endpoint every tick.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.database import AsyncSessionLocal
from app.models.db import (
    Dataset,
    IngestionRun,
    LiveSnapshot,
    LiveStreamPoint,
    QuarantineRow,
    SourceType,
)
from app.services.ingestion import persist_validation_result
from app.services.sources import (
    SourceFetchError,
    fetch_source_to_temp,
)
from app.services.validator import (
    FileTooLargeError,
    ValidationError,
    validate_file,
)

logger = logging.getLogger(__name__)

STREAM_FAILURE_BACKOFF_SECONDS = 15
STREAM_WINDOW_MAX_MINUTES = 15

# In-process wake-up signal for the scheduler loop (set by the running loop,
# nudged by dataset create/update handlers). Without it, a dataset enabled
# while the loop is in its idle sleep (up to LIVE_PULL_TICK_SECONDS) would
# not stream until that sleep expired — Start pull looked broken for ~30s.
_wake_event: asyncio.Event | None = None
_attempts_state: dict[str, datetime] | None = None


def wake_live_scheduler(dataset_id: str | None = None) -> None:
    """Wake the live-pull loop now and clear any failure backoff for a dataset.

    Called from async route handlers (same event loop as the scheduler), so
    setting the event here is safe. No-op when the loop is not running (e.g.
    scheduler disabled in tests that call the API without the loop).
    """
    if dataset_id is not None and _attempts_state is not None:
        _attempts_state.pop(dataset_id, None)
    if _wake_event is not None:
        _wake_event.set()


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)



def stream_config(config: dict[str, Any] | None) -> tuple[bool, int, int]:
    """(enabled, interval_seconds, window_minutes) clamped to 1–60s / 1–15m."""
    config = config or {}
    if "stream_enabled" in config:
        enabled = bool(config.get("stream_enabled"))
    else:
        enabled = bool(config.get("auto_pull_enabled", True))
    try:
        interval = int(config.get("stream_interval_seconds") or 1)
    except (TypeError, ValueError):
        interval = 1
    try:
        window = int(config.get("stream_window_minutes") or 15)
    except (TypeError, ValueError):
        window = 15
    return (
        enabled,
        min(max(interval, 1), 60),
        min(max(window, 1), STREAM_WINDOW_MAX_MINUTES),
    )


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(64 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


async def prune_stream_window(
    db: AsyncSession, dataset_id: str, *, now: datetime, window_minutes: int
) -> int:
    """Delete points older than the window plus their linked runs/snapshots.

    History rolls with the window: API runs older than the cutoff are
    deleted too (with any remaining points, snapshots, and quarantine
    rows), even when they were created by manual/minute pulls that never
    produced stream points.
    """
    cutoff = _as_utc(now) - timedelta(minutes=window_minutes)
    expired_run_ids = (
        await db.execute(
            select(LiveStreamPoint.run_id).where(
                LiveStreamPoint.dataset_id == dataset_id,
                LiveStreamPoint.captured_at < cutoff,
            )
        )
    ).scalars().all()
    old_run_ids = (
        await db.execute(
            select(IngestionRun.id).where(
                IngestionRun.dataset_id == dataset_id,
                IngestionRun.source_type == SourceType.API,
                IngestionRun.created_at < cutoff,
            )
        )
    ).scalars().all()
    result = await db.execute(
        delete(LiveStreamPoint).where(
            LiveStreamPoint.dataset_id == dataset_id,
            LiveStreamPoint.captured_at < cutoff,
        )
    )
    deleted_points = result.rowcount or 0
    run_ids = [
        run_id for run_id in dict.fromkeys([*expired_run_ids, *old_run_ids]) if run_id
    ]
    if run_ids:
        extra_points = await db.execute(
            delete(LiveStreamPoint).where(LiveStreamPoint.run_id.in_(run_ids))
        )
        deleted_points += extra_points.rowcount or 0
        await db.execute(delete(QuarantineRow).where(QuarantineRow.run_id.in_(run_ids)))
        await db.execute(delete(LiveSnapshot).where(LiveSnapshot.run_id.in_(run_ids)))
        await db.execute(delete(IngestionRun).where(IngestionRun.id.in_(run_ids)))
    return deleted_points


async def _stream_one(
    session_factory: async_sessionmaker[AsyncSession],
    dataset_id: str,
    settings: Settings,
    *,
    now: datetime,
    attempts_state: dict[str, datetime] | None,
) -> dict[str, Any] | None:
    """Fetch once; store changed rows as stream points in the rolling window."""
    async with session_factory() as db:
        dataset = await db.get(Dataset, dataset_id)
        if dataset is None or dataset.source_type != SourceType.API:
            return None
        enabled, interval, window = stream_config(dataset.source_config)
        if not enabled:
            return None
        if attempts_state is not None:
            next_attempt = attempts_state.get(dataset_id)
            if next_attempt is not None and now < _as_utc(next_attempt):
                return None

        # Rolling window: expire old points (and their runs) first, even
        # if this fetch then fails or dedupes.
        await prune_stream_window(db, dataset_id, now=now, window_minutes=window)
        await db.commit()

        config = dict(dataset.source_config or {})
        url = config.get("endpoint_url")
        if not url:
            return {
                "dataset_id": dataset.id,
                "dataset_name": dataset.name,
                "status": "failed",
                "error": "Live data API endpoint is not configured",
            }
        headers: dict[str, str] = {}
        if config.get("auth_header") and config.get("auth_token"):
            headers[str(config["auth_header"])] = str(config["auth_token"])
        path, _size = await fetch_source_to_temp(
            url=str(url),
            headers=headers,
            max_bytes=settings.max_upload_bytes,
            format_hint=str(config.get("format") or "auto"),
        )
        try:
            payload_hash = await asyncio.to_thread(_file_sha256, path)
            last_hash = (
                await db.execute(
                    select(LiveStreamPoint.payload_hash)
                    .where(LiveStreamPoint.dataset_id == dataset_id)
                    .order_by(
                        LiveStreamPoint.captured_at.desc(),
                        LiveStreamPoint.row_index.desc(),
                    )
                    .limit(1)
                )
            ).scalar_one_or_none()
            if last_hash is not None and last_hash == payload_hash:
                if attempts_state is not None:
                    attempts_state[dataset_id] = now + timedelta(seconds=interval)
                return {
                    "dataset_id": dataset.id,
                    "dataset_name": dataset.name,
                    "status": "deduped",
                    "points": 0,
                }
            result = await asyncio.to_thread(
                validate_file,
                path,
                rule_config=dataset.rule_config,
                max_quarantine_rows=settings.max_quarantine_rows,
            )
        finally:
            path.unlink(missing_ok=True)

        # Stop may have landed while the fetch/validation was in flight:
        # re-read the config and drop the result instead of storing points.
        await db.refresh(dataset)
        if not stream_config(dataset.source_config)[0]:
            return {
                "dataset_id": dataset.id,
                "dataset_name": dataset.name,
                "status": "stopped",
                "points": 0,
            }

        run = await persist_validation_result(
            db,
            dataset,
            result,
            source_type=SourceType.API,
            now=now,
            replace_previous=False,
            create_quality_alert=False,
            ignore_retention_policies=True,
        )
        for index, row in enumerate(result.sample_rows):
            db.add(
                LiveStreamPoint(
                    dataset_id=dataset.id,
                    run_id=run.id,
                    captured_at=now,
                    payload_hash=payload_hash,
                    row_index=index,
                    row=dict(row),
                    created_at=now,
                )
            )
        await db.commit()
        if attempts_state is not None:
            attempts_state[dataset_id] = now + timedelta(seconds=interval)
        return {
            "dataset_id": dataset.id,
            "dataset_name": dataset.name,
            "status": "stored",
            "run_id": run.id,
            "run_status": run.status.value,
            "points": len(result.sample_rows),
            "total_rows": run.total_rows,
        }


async def run_stream_cycle(
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    *,
    settings: Settings | None = None,
    now: datetime | None = None,
    dataset_ids: list[str] | None = None,
    attempts_state: dict[str, datetime] | None = None,
) -> list[dict[str, Any]]:
    """Stream-fetch every stream-enabled API dataset that is due."""
    settings = settings or get_settings()
    factory = session_factory or AsyncSessionLocal
    now = _as_utc(now or datetime.now(UTC))

    stmt = select(Dataset.id).where(Dataset.source_type == SourceType.API)
    if dataset_ids is not None:
        stmt = stmt.where(Dataset.id.in_(dataset_ids))
    async with factory() as db:
        ids = list((await db.execute(stmt)).scalars().all())

    if attempts_state is not None:
        for stale_id in set(attempts_state) - set(ids):
            attempts_state.pop(stale_id, None)

    async def _guarded(dataset_id: str) -> dict[str, Any] | None:
        try:
            outcome = await _stream_one(
                factory, dataset_id, settings, now=now, attempts_state=attempts_state
            )
        except (SourceFetchError, FileTooLargeError, ValidationError) as exc:
            if attempts_state is not None:
                attempts_state[dataset_id] = now + timedelta(
                    seconds=STREAM_FAILURE_BACKOFF_SECONDS
                )
            logger.warning("Live stream fetch failed for dataset %s: %s", dataset_id, exc)
            return {"dataset_id": dataset_id, "status": "failed", "error": str(exc)}
        except Exception:  # pragma: no cover - keep the scheduler alive
            logger.exception("Live stream crashed for dataset %s", dataset_id)
            if attempts_state is not None:
                attempts_state[dataset_id] = now + timedelta(
                    seconds=STREAM_FAILURE_BACKOFF_SECONDS
                )
            return {"dataset_id": dataset_id, "status": "failed", "error": "internal error"}
        if outcome is None and attempts_state is not None:
            attempts_state.pop(dataset_id, None)
        return outcome

    # Fetch datasets in parallel so one slow upstream does not delay the
    # others; each dataset still dedupes/prunes independently.
    gathered = await asyncio.gather(*(_guarded(dataset_id) for dataset_id in ids))
    return [outcome for outcome in gathered if outcome is not None]


async def _sleep_seconds(
    session_factory: async_sessionmaker[AsyncSession] | None,
    settings: Settings,
    attempts_state: dict[str, datetime] | None = None,
) -> float:
    """Sleep until the next due stream attempt, capped by the scheduler tick."""
    if not settings.live_stream_scheduler_enabled:
        return float(settings.live_pull_tick_seconds)
    if attempts_state:
        soonest = min(_as_utc(value) for value in attempts_state.values())
        delta = (soonest - datetime.now(UTC)).total_seconds()
        return float(min(settings.live_pull_tick_seconds, max(delta, 0.05)))
    factory = session_factory or AsyncSessionLocal
    try:
        async with factory() as db:
            configs = (
                await db.execute(
                    select(Dataset.source_config).where(
                        Dataset.source_type == SourceType.API
                    )
                )
            ).scalars().all()
    except Exception:  # pragma: no cover - fall back to the plain tick
        return float(settings.live_pull_tick_seconds)
    intervals = [
        interval for enabled, interval, _window in map(stream_config, configs) if enabled
    ]
    if intervals:
        return float(min(settings.live_pull_tick_seconds, min(intervals)))
    return float(settings.live_pull_tick_seconds)


async def live_pull_loop(
    stop_event: asyncio.Event,
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    settings: Settings | None = None,
) -> None:
    """Sleep until the next tick, stream what is due; repeat."""
    global _wake_event, _attempts_state
    settings = settings or get_settings()
    attempts_state: dict[str, datetime] = {}
    wake_event = asyncio.Event()
    _wake_event = wake_event
    _attempts_state = attempts_state
    try:
        while not stop_event.is_set():
            # Clear before the DB-backed sleep calculation: a toggle landing
            # after the calculation sets the event, which the wait below
            # then observes immediately instead of sleeping it away.
            wake_event.clear()
            try:
                wait_seconds = await _sleep_seconds(session_factory, settings, attempts_state)
            except Exception:  # pragma: no cover - keep the worker alive
                wait_seconds = float(settings.live_pull_tick_seconds)
            # Sleep in <=1s slices so shutdown stays responsive while the
            # wake event (Start pull / settings change) cuts the wait short.
            remaining = float(wait_seconds)
            while remaining > 0 and not stop_event.is_set() and not wake_event.is_set():
                step = min(remaining, 1.0)
                await asyncio.sleep(step)
                remaining -= step
            if stop_event.is_set():
                break  # stop requested while waiting
            if not settings.live_stream_scheduler_enabled:
                continue
            try:
                await run_stream_cycle(
                    session_factory, settings=settings, attempts_state=attempts_state
                )
            except Exception:  # pragma: no cover - keep the worker alive
                logger.exception("Live stream cycle failed; will retry")
    finally:
        if _wake_event is wake_event:
            _wake_event = None
        if _attempts_state is attempts_state:
            _attempts_state = None
