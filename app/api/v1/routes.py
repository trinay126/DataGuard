"""DataGuard REST API (mounted under ``/api/v1``)."""

from __future__ import annotations

import asyncio
import secrets
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from fastapi import (
    APIRouter,
    Body,
    Depends,
    File,
    HTTPException,
    Query,
    Request,
    Response,
    UploadFile,
)
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.cache import CacheService
from app.core.config import Settings
from app.core.database import get_db
from app.core.security import (
    create_access_token,
    dummy_verify_password,
    get_current_user,
    hash_password,
    verify_password,
)
from app.models.db import (
    Dataset,
    IngestionRun,
    LiveSnapshot,
    LiveStreamPoint,
    QuarantineRow,
    RunStatus,
    SlaAlert,
    SourceType,
    User,
)
from app.schemas.contracts import (
    AlertOut,
    ByokStatusOut,
    ByokTestOut,
    ByokUpdateIn,
    ChatRequest,
    ChatResponse,
    ContractGenerateRequest,
    ContractGenerateResponse,
    DatasetDetailOut,
    DatasetOut,
    DatasetRegister,
    DatasetUpdate,
    DemoLoginIn,
    IngestResult,
    LiveSnapshotOut,
    LiveStreamOut,
    LiveTrackingOut,
    QuarantinePage,
    QuarantineRowOut,
    ReplayAllOut,
    RuleConfig,
    RunDataOut,
    RunPage,
    SLAStatusOut,
    SourceConfigIn,
    SourceConfigOut,
    TokenResponse,
    UserLogin,
    UserOut,
    UserRegister,
)
from app.services.ai_agent import (
    ContractParseError,
    chat_copilot,
    generate_rule_contract,
)
from app.services.demo import (
    create_demo_user,
    demo_email_for_identity,
    get_demo_user,
    is_demo_email,
    purge_expired_demo_users,
)
from app.services.ingestion import (
    LatestRunInfo,
    apply_retention,
    find_run_by_idempotency,
    ingest_result_payload,
    latest_run_info,
    persist_validation_result,
    run_to_out,
    scope_idempotency_key,
    sla_cache_key,
)
from app.services.live_scheduler import stream_config, wake_live_scheduler
from app.services.llm_providers import (
    PROVIDER_REGISTRY,
    LLMConfig,
    encrypt_api_key,
    key_last4,
    probe_llm_config,
    provider_public_list,
    resolve_llm_config,
)
from app.services.sla import compute_sla_snapshot
from app.services.sources import (
    SourceFetchError,
    fetch_source_to_temp,
    json_records_to_csv,
)
from app.services.validator import (
    FileTooLargeError,
    ValidationError,
    stream_upload_to_temp,
    validate_file,
)

router = APIRouter(prefix="/api/v1")

_ALLOWED_SUFFIXES = {".csv", ".parquet", ".json"}
_MAX_IDEMPOTENCY_KEY_LENGTH = 128


# ------------------------------------------------------------------ helpers
def _cache(request: Request) -> CacheService:
    return request.app.state.cache


def _settings(request: Request) -> Settings:
    return request.app.state.settings


async def _owned_dataset(db: AsyncSession, user_id: str, dataset_id: str) -> Dataset:
    dataset = (
        await db.execute(
            select(Dataset).where(Dataset.id == dataset_id, Dataset.owner_id == user_id)
        )
    ).scalar_one_or_none()
    if dataset is None:
        raise HTTPException(status_code=404, detail="dataset not found")
    return dataset


async def _token_for(user: User) -> TokenResponse:
    return TokenResponse(
        access_token=create_access_token(user.id),
        token_type="bearer",
        user=UserOut(
            id=user.id,
            email=user.email,
            created_at=user.created_at,
            is_demo=is_demo_email(user.email),
        ),
    )


def _dataset_out(dataset: Dataset, latest: LatestRunInfo | None = None) -> DatasetOut:
    return DatasetOut(
        id=dataset.id,
        name=dataset.name,
        source_type=dataset.source_type,
        source_config=SourceConfigOut.from_storage(
            dataset.source_type, dataset.source_config or {}
        ),
        sla_interval_minutes=dataset.sla_interval_minutes,
        rule_config=RuleConfig.model_validate(dataset.rule_config or {}),
        last_ingested_at=dataset.last_ingested_at,
        is_sla_breached=dataset.is_sla_breached,
        created_at=dataset.created_at,
        latest_run_status=latest.status if latest else None,
        last_run_at=latest.created_at if latest else None,
        latest_checks=latest.checks if latest else [],
    )


def _parse_idempotency_key(request: Request) -> str | None:
    if "x-idempotency-key" not in request.headers:
        return None
    raw = request.headers.get("x-idempotency-key") or ""
    key = raw.strip()
    if not key:
        raise HTTPException(status_code=422, detail="X-Idempotency-Key cannot be empty")
    if len(key) > _MAX_IDEMPOTENCY_KEY_LENGTH:
        raise HTTPException(
            status_code=422,
            detail=f"X-Idempotency-Key must be at most {_MAX_IDEMPOTENCY_KEY_LENGTH} characters",
        )
    if any(ord(char) < 32 or ord(char) == 127 for char in key):
        raise HTTPException(
            status_code=422, detail="X-Idempotency-Key contains control characters"
        )
    return key


async def _enforce_ingest_rate_limit(
    cache: CacheService, owner_id: str, settings: Settings
) -> tuple[int, int]:
    allowed, remaining, retry_after = await cache.check_rate_limit(
        f"ratelimit:ingest:{owner_id}",
        settings.rate_limit_max_requests,
        settings.rate_limit_window_seconds,
    )
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail=(
                "ingestion rate limit exceeded; retry in "
                f"{retry_after} second(s)"
            ),
            headers={"Retry-After": str(retry_after), "X-RateLimit-Remaining": "0"},
        )
    return remaining, retry_after


async def _cached_idempotent_replay(
    cache: CacheService, scoped_key: str | None, response: Response
) -> IngestResult | None:
    if scoped_key is None:
        return None
    cached = await cache.get_idempotent(scoped_key)
    if cached is None:
        return None
    replay = IngestResult.model_validate({**cached, "idempotent_replay": True})
    response.status_code = 200
    response.headers["X-Idempotency-Replayed"] = "true"
    return replay


async def _db_idempotent_replay(
    db: AsyncSession,
    cache: CacheService,
    dataset: Dataset,
    scoped_key: str | None,
    client_key: str | None,
    response: Response,
) -> IngestResult | None:
    if scoped_key is None:
        return None
    existing = await find_run_by_idempotency(
        db, dataset, scoped_key, client_key=client_key
    )
    if existing is None:
        return None
    await cache.set_idempotent(scoped_key, ingest_result_payload(existing))
    response.status_code = 200
    response.headers["X-Idempotency-Replayed"] = "true"
    return existing


async def _validate_and_persist(
    db: AsyncSession,
    cache: CacheService,
    settings: Settings,
    dataset: Dataset,
    path: Path,
    *,
    source_type: SourceType,
    scoped_key: str | None,
    client_key: str | None,
    owner_id: str,
    response: Response,
) -> IngestResult:
    try:
        result = await asyncio.to_thread(
            validate_file,
            path,
            rule_config=dataset.rule_config,
            max_quarantine_rows=settings.max_quarantine_rows,
        )
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from None

    try:
        ingest_result = await persist_validation_result(
            db,
            dataset,
            result,
            idempotency_key=scoped_key,
            client_key=client_key,
            source_type=source_type,
        )
    except IntegrityError:
        # A concurrent request with the same idempotency key won the race.
        await db.rollback()
        replay = None
        if scoped_key is not None:
            fresh_dataset = await _owned_dataset(db, owner_id, dataset.id)
            replay = await find_run_by_idempotency(
                db, fresh_dataset, scoped_key, client_key=client_key
            )
        if replay is None:
            raise HTTPException(
                status_code=409,
                detail="idempotency conflict while saving the run; please retry",
            ) from None
        ingest_result = replay

    await cache.delete(sla_cache_key(owner_id))
    if scoped_key is not None:
        await cache.set_idempotent(scoped_key, ingest_result_payload(ingest_result))
        if ingest_result.idempotent_replay:
            response.status_code = 200
            response.headers["X-Idempotency-Replayed"] = "true"
        else:
            response.headers["X-Idempotency-Replayed"] = "false"
    return ingest_result


async def _read_uploaded_file(
    file: UploadFile, settings: Settings
) -> tuple[Path, int]:
    suffix = Path(file.filename or "").suffix.lower()
    if suffix not in _ALLOWED_SUFFIXES:
        raise HTTPException(
            status_code=422,
            detail=(
                "only .csv, .parquet, and .json files are supported "
                "(save Excel (.xlsx) files as .csv first)"
            ),
        )
    try:
        path, size = await stream_upload_to_temp(file, settings.max_upload_bytes)
    except FileTooLargeError as exc:
        raise HTTPException(status_code=413, detail=str(exc)) from None
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from None
    if suffix != ".json" or size == 0:
        return path, size
    # JSON uploads share the Live API converter so both paths accept the same
    # shapes (arrays of objects, wrapped arrays, columnar blocks, etc.).
    converted = path.with_suffix(".csv")
    try:
        csv_size = await asyncio.to_thread(json_records_to_csv, path, converted)
    except SourceFetchError as exc:
        path.unlink(missing_ok=True)
        converted.unlink(missing_ok=True)
        raise HTTPException(status_code=422, detail=str(exc)) from None
    path.unlink(missing_ok=True)
    if csv_size > settings.max_upload_bytes:
        converted.unlink(missing_ok=True)
        raise HTTPException(
            status_code=413,
            detail=(
                "file exceeds the "
                f"{settings.max_upload_bytes // (1024 * 1024)} MB upload limit"
            ),
        )
    return converted, csv_size


# --------------------------------------------------------------------- auth
@router.post("/auth/register", response_model=TokenResponse, status_code=201)
async def register(payload: UserRegister, db: AsyncSession = Depends(get_db)) -> TokenResponse:
    if is_demo_email(payload.email):
        raise HTTPException(
            status_code=422,
            detail="this email domain is reserved for demo workspaces",
        )
    existing = (
        await db.execute(select(User).where(User.email == payload.email))
    ).scalar_one_or_none()
    if existing is not None:
        raise HTTPException(
            status_code=409, detail="an account with this email already exists"
        )
    hashed = await asyncio.to_thread(hash_password, payload.password)
    user = User(email=payload.email, hashed_password=hashed)
    db.add(user)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(
            status_code=409, detail="an account with this email already exists"
        ) from None
    await db.refresh(user)
    return await _token_for(user)


@router.post("/auth/login", response_model=TokenResponse)
async def login(payload: UserLogin, db: AsyncSession = Depends(get_db)) -> TokenResponse:
    user = (
        await db.execute(select(User).where(User.email == payload.email))
    ).scalar_one_or_none()
    valid = False
    if user is None:
        # Keep unknown-email and wrong-password timings comparable.
        await asyncio.to_thread(dummy_verify_password, payload.password)
    else:
        valid = await asyncio.to_thread(
            verify_password, payload.password, user.hashed_password
        )
    if user is None or not valid:
        raise HTTPException(
            status_code=401,
            detail="invalid email or password",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return await _token_for(user)


@router.post("/auth/demo", response_model=TokenResponse, status_code=201)
async def demo_login(
    request: Request,
    response: Response,
    db: AsyncSession = Depends(get_db),
    payload: DemoLoginIn | None = Body(default=None),
) -> TokenResponse:
    """Return the caller's demo workspace JWT, creating it on first use.

    Identity is the browser's persistent ``system_id`` when sent, otherwise
    the client IP; either way it is hashed into a deterministic demo email,
    so a returning visitor lands back in their saved workspace (datasets,
    runs, BYOK settings intact) instead of a fresh empty one. The per-IP
    rate limit applies only to *creating* new workspaces — returning costs
    nothing. Old demo users are purged opportunistically on each login, so
    an identity whose workspace expired simply starts empty again.
    """
    settings = _settings(request)
    if not settings.demo_login_enabled:
        raise HTTPException(status_code=404, detail="demo login is disabled")

    await purge_expired_demo_users(db, settings.demo_login_ttl_hours)

    client_host = request.client.host if request.client else "unknown"
    system_id = (payload.system_id or "").strip() if payload else ""
    identity = system_id or f"ip:{client_host}"
    email = demo_email_for_identity(identity)

    response.headers["X-Demo-Workspace"] = "true"
    response.headers["X-Demo-TTL-Hours"] = str(settings.demo_login_ttl_hours)

    existing = await get_demo_user(db, email)
    if existing is not None:
        response.headers["X-RateLimit-Remaining"] = str(settings.demo_login_max_per_hour)
        return await _token_for(existing)

    allowed, remaining, retry_after = await _cache(request).check_rate_limit(
        f"ratelimit:demo:{client_host}",
        settings.demo_login_max_per_hour,
        3600,
    )
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail="too many demo workspaces created from this address; try again later",
            headers={"Retry-After": str(retry_after)},
        )
    response.headers["X-RateLimit-Remaining"] = str(remaining)

    user = await create_demo_user(db, email=email)
    return await _token_for(user)


# ----------------------------------------------------------------- datasets
@router.post("/datasets/register", response_model=DatasetOut, status_code=201)
async def register_dataset(
    payload: DatasetRegister,
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> DatasetOut:
    trigger_token = (
        secrets.token_urlsafe(24) if payload.source_type == SourceType.S3 else None
    )
    dataset = Dataset(
        owner_id=user.id,
        name=payload.name,
        source_type=payload.source_type,
        source_config=payload.source_config.to_storage(payload.source_type),
        trigger_token=trigger_token,
        sla_interval_minutes=payload.sla_interval_minutes,
        rule_config=payload.rule_config.model_dump(mode="json"),
    )
    db.add(dataset)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(
            status_code=409,
            detail=f"you already have a dataset named '{payload.name}'",
        ) from None
    await db.refresh(dataset)
    await _cache(request).delete(sla_cache_key(user.id))
    if payload.source_type == SourceType.API:
        # A streaming dataset created while the scheduler is in its idle
        # sleep must start pulling now, not at the next tick.
        wake_live_scheduler(dataset.id)
    return _dataset_out(dataset)


@router.get("/datasets", response_model=list[DatasetOut])
async def list_datasets(
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> list[DatasetOut]:
    datasets = (
        await db.execute(
            select(Dataset)
            .where(Dataset.owner_id == user.id)
            .order_by(Dataset.created_at.desc(), Dataset.name.asc())
        )
    ).scalars().all()
    latest = await latest_run_info(db, [dataset.id for dataset in datasets])
    return [_dataset_out(dataset, latest.get(dataset.id)) for dataset in datasets]


@router.get("/datasets/{dataset_id}", response_model=DatasetDetailOut)
async def get_dataset(
    dataset_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> DatasetDetailOut:
    dataset = await _owned_dataset(db, user.id, dataset_id)
    latest = (await latest_run_info(db, [dataset.id])).get(dataset.id)
    latest_run = (
        await db.execute(
            select(IngestionRun)
            .where(IngestionRun.dataset_id == dataset.id)
            .order_by(IngestionRun.created_at.desc(), IngestionRun.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()

    status_counts: dict[RunStatus, int] = {}
    count_rows = (
        await db.execute(
            select(IngestionRun.status, func.count(IngestionRun.id))
            .where(IngestionRun.dataset_id == dataset.id)
            .group_by(IngestionRun.status)
        )
    ).all()
    for status, count in count_rows:
        status_counts[status] = int(count)
    quarantine_count = int(
        (
            await db.execute(
                select(func.count(QuarantineRow.id)).where(
                    QuarantineRow.dataset_id == dataset.id
                )
            )
        ).scalar_one()
        or 0
    )
    open_alert_count = int(
        (
            await db.execute(
                select(func.count(SlaAlert.id)).where(
                    SlaAlert.dataset_id == dataset.id, SlaAlert.resolved.is_(False)
                )
            )
        ).scalar_one()
        or 0
    )
    base = _dataset_out(dataset, latest)
    breached = bool(dataset.is_sla_breached) or (
        latest is not None and latest.status == RunStatus.BLOCKED
    )
    return DatasetDetailOut(
        **base.model_dump(),
        trigger_token=(
            dataset.trigger_token if dataset.source_type == SourceType.S3 else None
        ),
        latest_run=run_to_out(latest_run, dataset.name) if latest_run else None,
        run_count=sum(status_counts.values()),
        passed_runs=status_counts.get(RunStatus.PASSED, 0),
        warned_runs=status_counts.get(RunStatus.WARNED, 0),
        blocked_runs=status_counts.get(RunStatus.BLOCKED, 0),
        quarantine_count=quarantine_count,
        open_alert_count=open_alert_count,
        healthy=not breached,
        breached=breached,
    )


def _merged_source_config(dataset: Dataset, incoming: SourceConfigIn) -> SourceConfigIn:
    existing = dict(dataset.source_config or {})

    def pick(field: str, default: Any = None) -> Any:
        if field in incoming.model_fields_set:
            return getattr(incoming, field)
        return existing.get(field, default)

    token = (
        (incoming.auth_token or None)
        if "auth_token" in incoming.model_fields_set
        else existing.get("auth_token")
    )
    fmt = (
        incoming.format
        if "format" in incoming.model_fields_set
        else (existing.get("format") or "auto")
    )
    merged = SourceConfigIn(
        endpoint_url=pick("endpoint_url"),
        format=fmt,
        auth_header=pick("auth_header"),
        auth_token=token,
        bucket=pick("bucket"),
        prefix=pick("prefix"),
        region=pick("region"),
        keep_latest_only=bool(pick("keep_latest_only", False)),
        retention_minutes=int(pick("retention_minutes", 0) or 0),
        auto_pull_enabled=bool(pick("auto_pull_enabled", True)),
        auto_pull_minutes=int(pick("auto_pull_minutes", 15) or 15),
        stream_enabled=bool(pick("stream_enabled", pick("auto_pull_enabled", True))),
        stream_interval_seconds=int(pick("stream_interval_seconds", 1) or 1),
        stream_window_minutes=int(pick("stream_window_minutes", 15) or 15),
    )
    try:
        merged.validate_for(dataset.source_type)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from None
    return merged


@router.get("/datasets/{dataset_id}/live", response_model=LiveTrackingOut)
async def get_live_tracking(
    dataset_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> LiveTrackingOut:
    """Latest sampled rows, recent pulls, and retention policy for a dataset."""
    dataset = await _owned_dataset(db, user.id, dataset_id)
    snapshot = (
        await db.execute(
            select(LiveSnapshot)
            .where(LiveSnapshot.dataset_id == dataset.id)
            .order_by(LiveSnapshot.created_at.desc(), LiveSnapshot.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    pulls = (
        await db.execute(
            select(IngestionRun)
            .where(IngestionRun.dataset_id == dataset.id)
            .order_by(IngestionRun.created_at.desc(), IngestionRun.id.desc())
            .limit(10)
        )
    ).scalars().all()
    config = dict(dataset.source_config or {})
    return LiveTrackingOut(
        dataset_id=dataset.id,
        source_type=dataset.source_type,
        latest=LiveSnapshotOut.model_validate(snapshot) if snapshot else None,
        pulls=[run_to_out(run, dataset.name) for run in pulls],
        keep_latest_only=bool(config.get("keep_latest_only", False)),
        retention_minutes=int(config.get("retention_minutes") or 0),
        generated_at=datetime.now(UTC),
    )


@router.get("/datasets/{dataset_id}/live/stream", response_model=LiveStreamOut)
async def get_live_stream(
    dataset_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> LiveStreamOut:
    """Points inside the rolling live window (default/maximum Last 15 min)."""
    dataset = await _owned_dataset(db, user.id, dataset_id)
    enabled, interval, window = stream_config(dataset.source_config)
    now = datetime.now(UTC)
    window_start = now - timedelta(minutes=window)
    total = int(
        (
            await db.execute(
                select(func.count(LiveStreamPoint.id)).where(
                    LiveStreamPoint.dataset_id == dataset.id,
                    LiveStreamPoint.captured_at >= window_start,
                )
            )
        ).scalar_one()
        or 0
    )
    points = (
        await db.execute(
            select(LiveStreamPoint)
            .where(
                LiveStreamPoint.dataset_id == dataset.id,
                LiveStreamPoint.captured_at >= window_start,
            )
            .order_by(
                LiveStreamPoint.captured_at.asc(),
                LiveStreamPoint.row_index.asc(),
                LiveStreamPoint.id.asc(),
            )
            .limit(5000)
        )
    ).scalars().all()
    latest = points[-1] if points else None
    latest_status = None
    if latest is not None and latest.run_id:
        latest_status = (
            await db.execute(
                select(IngestionRun.status).where(IngestionRun.id == latest.run_id)
            )
        ).scalar_one_or_none()
    columns: list[str] = []
    if latest is not None and isinstance(latest.row, dict):
        columns = list(latest.row.keys())
    return LiveStreamOut(
        dataset_id=dataset.id,
        source_type=dataset.source_type,
        stream_enabled=enabled and dataset.source_type == SourceType.API,
        interval_seconds=interval,
        window_minutes=window,
        tag=f"Last {window} min",
        window_start=window_start,
        generated_at=now,
        total_points=total,
        latest_captured_at=latest.captured_at if latest else None,
        latest_quality_status=latest_status,
        columns=columns,
        points=[
            {
                "id": point.id,
                "run_id": point.run_id,
                "captured_at": point.captured_at,
                "row": point.row or {},
            }
            for point in points
        ],
    )


@router.patch("/datasets/{dataset_id}", response_model=DatasetOut)
async def update_dataset(
    dataset_id: str,
    payload: DatasetUpdate,
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> DatasetOut:
    dataset = await _owned_dataset(db, user.id, dataset_id)
    if payload.name is not None:
        dataset.name = payload.name
    if payload.sla_interval_minutes is not None:
        dataset.sla_interval_minutes = payload.sla_interval_minutes
    if payload.rule_config is not None:
        dataset.rule_config = payload.rule_config.model_dump(mode="json")
    if payload.source_config is not None:
        merged = _merged_source_config(dataset, payload.source_config)
        dataset.source_config = merged.to_storage(dataset.source_type)
        await db.flush()
        await apply_retention(db, dataset)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(
            status_code=409,
            detail=f"you already have a dataset named '{payload.name}'",
        ) from None
    await db.refresh(dataset)
    await _cache(request).delete(sla_cache_key(user.id))
    if payload.source_config is not None:
        # Start/Stop pull (and any source-config edit) must take effect in
        # the scheduler immediately — wake it and drop failure backoff.
        wake_live_scheduler(dataset.id)
    latest = (await latest_run_info(db, [dataset.id])).get(dataset.id)
    return _dataset_out(dataset, latest)


@router.delete("/datasets/{dataset_id}", status_code=204)
async def delete_dataset(
    dataset_id: str,
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> Response:
    dataset = await _owned_dataset(db, user.id, dataset_id)
    # Permanent purge, children first: every row referencing this dataset
    # is deleted explicitly (never relying on FK cascade alone), so nothing
    # of the dataset survives in the database after a delete.
    await db.execute(delete(LiveStreamPoint).where(LiveStreamPoint.dataset_id == dataset.id))
    await db.execute(delete(LiveSnapshot).where(LiveSnapshot.dataset_id == dataset.id))
    await db.execute(delete(QuarantineRow).where(QuarantineRow.dataset_id == dataset.id))
    await db.execute(delete(SlaAlert).where(SlaAlert.dataset_id == dataset.id))
    await db.execute(delete(IngestionRun).where(IngestionRun.dataset_id == dataset.id))
    await db.delete(dataset)
    await db.commit()
    await _cache(request).delete(sla_cache_key(user.id))
    return Response(status_code=204)


# --------------------------------------------------------------------- runs
@router.get("/runs", response_model=RunPage)
async def list_runs(
    dataset_id: str | None = Query(default=None),
    status: RunStatus | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> RunPage:
    stmt = (
        select(IngestionRun, Dataset.name)
        .join(Dataset, IngestionRun.dataset_id == Dataset.id)
        .where(Dataset.owner_id == user.id)
    )
    count_stmt = (
        select(func.count(IngestionRun.id))
        .join(Dataset, IngestionRun.dataset_id == Dataset.id)
        .where(Dataset.owner_id == user.id)
    )
    if dataset_id is not None:
        dataset = await _owned_dataset(db, user.id, dataset_id)
        stmt = stmt.where(IngestionRun.dataset_id == dataset.id)
        count_stmt = count_stmt.where(IngestionRun.dataset_id == dataset.id)
    if status is not None:
        stmt = stmt.where(IngestionRun.status == status)
        count_stmt = count_stmt.where(IngestionRun.status == status)
    total = int((await db.execute(count_stmt)).scalar_one() or 0)
    rows = (
        await db.execute(
            stmt.order_by(IngestionRun.created_at.desc(), IngestionRun.id.desc())
            .limit(limit)
            .offset(offset)
        )
    ).all()
    return RunPage(
        items=[run_to_out(run, dataset_name) for run, dataset_name in rows],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/runs/{run_id}/data", response_model=RunDataOut)
async def get_run_data(
    run_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> RunDataOut:
    """Actual rows + column profile stored for one run.

    Stream runs serve their captured points; other runs serve the run's
    live snapshot. Data rolled out of retention returns ``unavailable``.
    """
    run = (
        await db.execute(
            select(IngestionRun)
            .join(Dataset, IngestionRun.dataset_id == Dataset.id)
            .where(IngestionRun.id == run_id, Dataset.owner_id == user.id)
        )
    ).scalar_one_or_none()
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    snapshot = (
        await db.execute(
            select(LiveSnapshot)
            .where(LiveSnapshot.run_id == run.id)
            .order_by(LiveSnapshot.created_at.desc(), LiveSnapshot.id.desc())
            .limit(1)
        )
    ).scalar_one_or_none()
    points = (
        await db.execute(
            select(LiveStreamPoint)
            .where(LiveStreamPoint.run_id == run.id)
            .order_by(LiveStreamPoint.captured_at.asc(), LiveStreamPoint.row_index.asc())
        )
    ).scalars().all()
    profile = list(snapshot.column_profile or []) if snapshot else []
    if points:
        rows = [dict(point.row or {}) for point in points]
        return RunDataOut(
            run_id=run.id,
            dataset_id=run.dataset_id,
            source="stream",
            captured_at=points[0].captured_at,
            columns=list(rows[0].keys()) if rows else [],
            rows=rows,
            profile=profile,
        )
    if snapshot is not None:
        return RunDataOut(
            run_id=run.id,
            dataset_id=run.dataset_id,
            source="snapshot",
            captured_at=snapshot.created_at,
            columns=list(snapshot.columns or []),
            rows=list(snapshot.rows or []),
            profile=profile,
        )
    return RunDataOut(run_id=run.id, dataset_id=run.dataset_id, source="unavailable")


# ------------------------------------------------------------------- ingest
@router.post("/ingest/{dataset_id}", response_model=IngestResult, status_code=201)
async def ingest(
    dataset_id: str,
    request: Request,
    response: Response,
    file: UploadFile = File(...),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> IngestResult:
    """Stream, validate against all three checks, quarantine, and record one upload."""
    settings = _settings(request)
    cache = _cache(request)
    user_id = user.id

    remaining, _retry = await _enforce_ingest_rate_limit(cache, user_id, settings)
    response.headers["X-RateLimit-Remaining"] = str(remaining)

    dataset = await _owned_dataset(db, user_id, dataset_id)
    client_key = _parse_idempotency_key(request)
    scoped_key = (
        scope_idempotency_key(user_id, dataset.id, client_key) if client_key else None
    )
    replay = await _cached_idempotent_replay(cache, scoped_key, response)
    if replay is not None:
        return replay
    replay = await _db_idempotent_replay(
        db, cache, dataset, scoped_key, client_key, response
    )
    if replay is not None:
        return replay

    path, size = await _read_uploaded_file(file, settings)
    try:
        if size == 0:
            raise HTTPException(status_code=422, detail="uploaded file is empty")
        return await _validate_and_persist(
            db,
            cache,
            settings,
            dataset,
            path,
            source_type=SourceType.UPLOAD,
            scoped_key=scoped_key,
            client_key=client_key,
            owner_id=user_id,
            response=response,
        )
    finally:
        path.unlink(missing_ok=True)


@router.post("/triggers/s3/{dataset_id}", response_model=IngestResult, status_code=201)
async def s3_trigger(
    dataset_id: str,
    request: Request,
    response: Response,
    file: UploadFile = File(...),
    db: AsyncSession = Depends(get_db),
) -> IngestResult:
    """Event-driven ingest endpoint for S3 trigger datasets (token authenticated)."""
    dataset = (
        await db.execute(select(Dataset).where(Dataset.id == dataset_id))
    ).scalar_one_or_none()
    if dataset is None:
        raise HTTPException(status_code=404, detail="dataset not found")
    if dataset.source_type != SourceType.S3:
        raise HTTPException(
            status_code=403, detail="dataset is not configured for S3 triggers"
        )
    provided = request.headers.get("x-trigger-token") or ""
    if (
        not dataset.trigger_token
        or not provided
        or not secrets.compare_digest(provided, dataset.trigger_token)
    ):
        raise HTTPException(status_code=401, detail="invalid or missing trigger token")

    settings = _settings(request)
    cache = _cache(request)
    owner_id = dataset.owner_id
    remaining, _retry = await _enforce_ingest_rate_limit(cache, owner_id, settings)
    response.headers["X-RateLimit-Remaining"] = str(remaining)

    client_key = _parse_idempotency_key(request)
    scoped_key = (
        scope_idempotency_key(owner_id, dataset.id, client_key) if client_key else None
    )
    replay = await _cached_idempotent_replay(cache, scoped_key, response)
    if replay is not None:
        return replay
    replay = await _db_idempotent_replay(
        db, cache, dataset, scoped_key, client_key, response
    )
    if replay is not None:
        return replay

    path, size = await _read_uploaded_file(file, settings)
    try:
        if size == 0:
            raise HTTPException(status_code=422, detail="uploaded file is empty")
        return await _validate_and_persist(
            db,
            cache,
            settings,
            dataset,
            path,
            source_type=SourceType.S3,
            scoped_key=scoped_key,
            client_key=client_key,
            owner_id=owner_id,
            response=response,
        )
    finally:
        path.unlink(missing_ok=True)


@router.post("/datasets/{dataset_id}/pull", response_model=IngestResult, status_code=201)
async def pull_dataset(
    dataset_id: str,
    request: Request,
    response: Response,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> IngestResult:
    """Fetch the configured Live data API URL, validate, and record a run."""
    settings = _settings(request)
    cache = _cache(request)
    user_id = user.id

    remaining, _retry = await _enforce_ingest_rate_limit(cache, user_id, settings)
    response.headers["X-RateLimit-Remaining"] = str(remaining)

    dataset = await _owned_dataset(db, user_id, dataset_id)
    if dataset.source_type != SourceType.API:
        raise HTTPException(
            status_code=422, detail="dataset is not configured for Live data API pulls"
        )
    config = dict(dataset.source_config or {})
    url = config.get("endpoint_url")
    if not url:
        raise HTTPException(
            status_code=422, detail="Live data API endpoint is not configured"
        )

    client_key = _parse_idempotency_key(request)
    scoped_key = (
        scope_idempotency_key(user_id, dataset.id, client_key) if client_key else None
    )
    replay = await _cached_idempotent_replay(cache, scoped_key, response)
    if replay is not None:
        return replay
    replay = await _db_idempotent_replay(
        db, cache, dataset, scoped_key, client_key, response
    )
    if replay is not None:
        return replay

    headers: dict[str, str] = {}
    if config.get("auth_header") and config.get("auth_token"):
        headers[str(config["auth_header"])] = str(config["auth_token"])
    try:
        path, size = await fetch_source_to_temp(
            url=str(url),
            headers=headers,
            max_bytes=settings.max_upload_bytes,
            format_hint=str(config.get("format") or "auto"),
        )
    except FileTooLargeError as exc:
        raise HTTPException(status_code=413, detail=str(exc)) from None
    except SourceFetchError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from None
    try:
        if size == 0:
            raise HTTPException(status_code=422, detail="source API returned an empty file")
        return await _validate_and_persist(
            db,
            cache,
            settings,
            dataset,
            path,
            source_type=SourceType.API,
            scoped_key=scoped_key,
            client_key=client_key,
            owner_id=user_id,
            response=response,
        )
    finally:
        path.unlink(missing_ok=True)


# ---------------------------------------------------------------------- SLA
@router.get("/sla/status", response_model=SLAStatusOut)
async def sla_status(
    request: Request,
    response: Response,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> SLAStatusOut:
    cache = _cache(request)
    settings = _settings(request)
    key = sla_cache_key(user.id)
    cached = await cache.get_json(key)
    if isinstance(cached, dict):
        response.headers["X-Cache"] = "HIT"
        return SLAStatusOut.model_validate(cached)

    snapshot = await compute_sla_snapshot(
        db, user.id, cache_ttl_seconds=settings.sla_cache_ttl_seconds
    )
    await cache.set_json(key, snapshot.model_dump(mode="json"), settings.sla_cache_ttl_seconds)
    response.headers["X-Cache"] = "MISS"
    return snapshot


# --------------------------------------------------------------- quarantine
@router.get("/quarantine/{dataset_id}", response_model=QuarantinePage)
async def list_quarantine(
    dataset_id: str,
    run_id: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> QuarantinePage:
    dataset = await _owned_dataset(db, user.id, dataset_id)
    conditions = [QuarantineRow.dataset_id == dataset.id]
    if run_id is not None:
        conditions.append(QuarantineRow.run_id == run_id)
    total = int(
        (
            await db.execute(
                select(func.count(QuarantineRow.id)).where(*conditions)
            )
        ).scalar_one()
        or 0
    )
    rows = (
        await db.execute(
            select(QuarantineRow, IngestionRun.status, IngestionRun.created_at)
            .join(IngestionRun, QuarantineRow.run_id == IngestionRun.id)
            .where(*conditions)
            .order_by(IngestionRun.created_at.desc(), QuarantineRow.row_number.asc())
            .limit(limit)
            .offset(offset)
        )
    ).all()
    items = [
        QuarantineRowOut(
            id=row.id,
            run_id=row.run_id,
            dataset_id=row.dataset_id,
            row_number=row.row_number,
            raw_data=row.raw_data,
            failure_reason=row.failure_reason,
            replayed=row.replayed,
            run_status=run_status,
            run_created_at=run_created_at,
        )
        for row, run_status, run_created_at in rows
    ]
    return QuarantinePage(items=items, total=total, limit=limit, offset=offset)


@router.post("/quarantine/{row_id}/replay", response_model=QuarantineRowOut)
async def replay_quarantine_row(
    row_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> QuarantineRowOut:
    found = (
        await db.execute(
            select(QuarantineRow, IngestionRun.status, IngestionRun.created_at)
            .join(IngestionRun, QuarantineRow.run_id == IngestionRun.id)
            .join(Dataset, QuarantineRow.dataset_id == Dataset.id)
            .where(QuarantineRow.id == row_id, Dataset.owner_id == user.id)
        )
    ).first()
    if found is None:
        raise HTTPException(status_code=404, detail="quarantine row not found")
    row, run_status, run_created_at = found
    if not row.replayed:
        row.replayed = True
        await db.commit()
    return QuarantineRowOut(
        id=row.id,
        run_id=row.run_id,
        dataset_id=row.dataset_id,
        row_number=row.row_number,
        raw_data=row.raw_data,
        failure_reason=row.failure_reason,
        replayed=row.replayed,
        run_status=run_status,
        run_created_at=run_created_at,
    )


@router.post("/quarantine/{dataset_id}/replay-all", response_model=ReplayAllOut)
async def replay_all_quarantine_rows(
    dataset_id: str,
    run_id: str | None = Query(default=None),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> ReplayAllOut:
    """Mark every pending quarantined row (optionally scoped to one run) replayed."""
    dataset = await _owned_dataset(db, user.id, dataset_id)
    conditions = [
        QuarantineRow.dataset_id == dataset.id,
        QuarantineRow.replayed.is_(False),
    ]
    if run_id is not None:
        conditions.append(QuarantineRow.run_id == run_id)
    result = await db.execute(
        update(QuarantineRow).where(*conditions).values(replayed=True)
    )
    await db.commit()
    return ReplayAllOut(
        dataset_id=dataset.id,
        run_id=run_id,
        replayed_count=result.rowcount or 0,
    )


# ------------------------------------------------------------------- alerts
def _alert_out(alert: SlaAlert, dataset_name: str | None) -> AlertOut:
    return AlertOut(
        id=alert.id,
        dataset_id=alert.dataset_id,
        dataset_name=dataset_name,
        alert_type=alert.alert_type,
        message=alert.message,
        resolved=alert.resolved,
        created_at=alert.created_at,
    )


@router.get("/alerts", response_model=list[AlertOut])
async def list_alerts(
    dataset_id: str | None = Query(default=None),
    resolved: bool | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=200),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> list[AlertOut]:
    stmt = (
        select(SlaAlert, Dataset.name)
        .join(Dataset, SlaAlert.dataset_id == Dataset.id)
        .where(Dataset.owner_id == user.id)
    )
    if dataset_id is not None:
        dataset = await _owned_dataset(db, user.id, dataset_id)
        stmt = stmt.where(SlaAlert.dataset_id == dataset.id)
    if resolved is not None:
        stmt = stmt.where(SlaAlert.resolved.is_(resolved))
    rows = (
        await db.execute(
            stmt.order_by(SlaAlert.resolved.asc(), SlaAlert.created_at.desc()).limit(limit)
        )
    ).all()
    return [_alert_out(alert, dataset_name) for alert, dataset_name in rows]


@router.patch("/alerts/{alert_id}/resolve", response_model=AlertOut)
async def resolve_alert(
    alert_id: str,
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> AlertOut:
    found = (
        await db.execute(
            select(SlaAlert, Dataset.name)
            .join(Dataset, SlaAlert.dataset_id == Dataset.id)
            .where(SlaAlert.id == alert_id, Dataset.owner_id == user.id)
        )
    ).first()
    if found is None:
        raise HTTPException(status_code=404, detail="alert not found")
    alert, dataset_name = found
    if not alert.resolved:
        alert.resolved = True
        await db.commit()
        # unresolved_alerts is part of the cached SLA payload.
        await _cache(request).delete(sla_cache_key(user.id))
    return _alert_out(alert, dataset_name)


# ----------------------------------------------------------------------- AI
@router.post("/ai/generate-contract", response_model=ContractGenerateResponse)
async def ai_generate_contract(
    payload: ContractGenerateRequest,
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> ContractGenerateResponse:
    try:
        llm_config, _source = await resolve_llm_config(db, user.id, _settings(request))
        return await generate_rule_contract(
            payload.description, _settings(request), llm_config=llm_config
        )
    except ContractParseError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from None


@router.post("/ai/chat", response_model=ChatResponse)
async def ai_chat(
    payload: ChatRequest,
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> ChatResponse:
    dataset_id = payload.dataset_id or None
    if dataset_id is not None:
        await _owned_dataset(db, user.id, dataset_id)
    return await chat_copilot(
        db, user.id, payload.message, _settings(request), dataset_id=dataset_id
    )


def _byok_status_out(config: LLMConfig | None, source: str) -> ByokStatusOut:
    providers = provider_public_list()
    if config is None:
        groq = PROVIDER_REGISTRY["groq"]
        return ByokStatusOut(
            configured=False,
            source="none",
            provider="groq",
            model=groq["default_model"],
            base_url=groq["base_url"],
            providers=providers,
        )
    return ByokStatusOut(
        configured=True,
        source=source,
        provider=config.provider,
        model=config.model,
        base_url=config.base_url,
        key_last4=key_last4(config.api_key),
        providers=providers,
    )


@router.get("/ai/byok", response_model=ByokStatusOut)
async def get_byok(
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> ByokStatusOut:
    """Masked BYOK status (never returns the key) + provider registry."""
    config, source = await resolve_llm_config(db, user.id, _settings(request))
    return _byok_status_out(config, source)


@router.put("/ai/byok", response_model=ByokStatusOut)
async def put_byok(
    payload: ByokUpdateIn,
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> ByokStatusOut:
    """Save this user's provider/model/base URL and (optionally) API key."""
    if payload.provider not in PROVIDER_REGISTRY:
        raise HTTPException(
            status_code=422, detail=f"unknown provider '{payload.provider}'"
        )
    spec = PROVIDER_REGISTRY[payload.provider]
    settings = _settings(request)
    if payload.clear_key:
        user.llm_api_key_encrypted = None
    elif payload.api_key and payload.api_key.strip():
        user.llm_api_key_encrypted = encrypt_api_key(settings, payload.api_key.strip())
    elif not user.llm_api_key_encrypted:
        raise HTTPException(
            status_code=422,
            detail="api_key is required to enable BYOK. Paste your API key (or keep a previously saved one).",
        )
    user.llm_provider = payload.provider
    user.llm_model = payload.model or spec["default_model"]
    user.llm_base_url = payload.base_url
    await db.commit()
    config, source = await resolve_llm_config(db, user.id, settings)
    return _byok_status_out(config, source)


@router.delete("/ai/byok", response_model=ByokStatusOut)
async def delete_byok(
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> ByokStatusOut:
    """Remove this user's saved BYOK key and provider settings."""
    user.llm_api_key_encrypted = None
    user.llm_provider = None
    user.llm_model = None
    user.llm_base_url = None
    await db.commit()
    config, source = await resolve_llm_config(db, user.id, _settings(request))
    return _byok_status_out(config, source)


@router.post("/ai/byok/test", response_model=ByokTestOut)
async def test_byok(
    request: Request,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> ByokTestOut:
    """Probe the effective provider/model/key with one tiny request."""
    config, _source = await resolve_llm_config(db, user.id, _settings(request))
    if config is None:
        raise HTTPException(
            status_code=400, detail="No API key configured. Add one first."
        )
    ok, message, latency_ms = await probe_llm_config(config)
    return ByokTestOut(
        ok=ok,
        provider=config.provider,
        model=config.model,
        latency_ms=latency_ms,
        message=message,
    )
