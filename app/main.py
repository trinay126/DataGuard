"""DataGuard FastAPI entrypoint.

Wires the versioned API (``/api/v1``), healthcheck (``/health``), global
error handlers, the background SLA heartbeat, and the static frontend
mounted at ``/``. Everything is configured through environment variables
so the same image runs locally, on Render/Railway, or in Docker.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from contextlib import asynccontextmanager, suppress
from pathlib import Path

# Allow `python app/main.py` (and absolute-path launches) to resolve this
# project's `app` package, `.env`, and default SQLite path even if the working
# directory is elsewhere or an unrelated editable `app` package is installed.
if __package__ in {None, ""}:
    _PROJECT_ROOT = Path(__file__).resolve().parent.parent
    if str(_PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(_PROJECT_ROOT))
    os.chdir(_PROJECT_ROOT)

from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.api.v1.routes import router as api_router
from app.core.cache import CacheService
from app.core.config import Settings, get_settings
from app.core.database import AsyncSessionLocal, dispose_db, init_db, ping_db
from app.schemas.contracts import HealthOut
from app.services.demo import purge_expired_demo_users
from app.services.live_scheduler import live_pull_loop
from app.services.sla_worker import sla_heartbeat_loop

logger = logging.getLogger(__name__)

APP_VERSION = "2.0.0"
BASE_DIR = Path(__file__).resolve().parent.parent
FRONTEND_DIR = BASE_DIR / "frontend"


class FrontendStaticFiles(StaticFiles):
    """Serve the SPA; browsers must revalidate so deploys are picked up."""

    async def get_response(self, path: str, scope):
        response = await super().get_response(path, scope)
        response.headers["Cache-Control"] = "no-cache"
        # Baseline hardening for the public demo. No Content-Security-Policy:
        # app.js uses a few inline event handlers, and a strict policy would
        # break them — revisit if those are ever removed.
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        return response


def create_app() -> FastAPI:
    settings = get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        cache: CacheService = app.state.cache
        await cache.startup()
        await init_db()

        try:
            async with AsyncSessionLocal() as session:
                removed = await purge_expired_demo_users(
                    session, settings.demo_login_ttl_hours
                )
            if removed:
                logger.info("Purged %s expired demo workspace(s)", removed)
        except Exception:  # pragma: no cover - cleanup must not block startup
            logger.exception("Demo workspace cleanup failed; continuing startup")

        stop_event = asyncio.Event()
        worker = asyncio.create_task(
            sla_heartbeat_loop(stop_event, settings=settings),
            name="dataguard-sla-heartbeat",
        )
        live_worker = asyncio.create_task(
            live_pull_loop(stop_event, settings=settings),
            name="dataguard-live-pull",
        )
        app.state.sla_worker = worker
        app.state.live_worker = live_worker
        app.state.sla_stop_event = stop_event
        try:
            yield
        finally:
            stop_event.set()
            for task in (worker, live_worker):
                try:
                    await asyncio.wait_for(task, timeout=5)
                except (TimeoutError, asyncio.CancelledError):
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
            await cache.close()
            await dispose_db()

    app = FastAPI(
        title="DataGuard",
        version=APP_VERSION,
        description=(
            "Data Quality & SLA Monitoring Engine — streamed Polars validation across Strict, "
            "Balanced, and Baseline checks, manual/API/S3 ingestion, dead-letter quarantine, "
            "idempotent ingestion, freshness heartbeat, and an AI SLA Copilot."
        ),
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.cache = CacheService(settings)

    if settings.allowed_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=settings.allowed_origins,
            allow_credentials=False,
            allow_methods=["*"],
            allow_headers=["*"],
            expose_headers=[
                "X-Cache",
                "X-Idempotency-Replayed",
                "X-RateLimit-Remaining",
                "X-Demo-Workspace",
                "X-Demo-TTL-Hours",
                "Retry-After",
            ],
        )

    # ------------------------------------------------------- error handlers
    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException):
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.detail},
            headers=getattr(exc, "headers", None),
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        errors = [
            {
                "loc": list(error.get("loc", [])),
                "msg": error.get("msg", "Invalid value"),
                "type": error.get("type", "value_error"),
            }
            for error in exc.errors()
        ]
        detail = "Invalid request"
        if errors:
            first = errors[0]
            location = ".".join(
                str(part) for part in first["loc"] if part not in {"body", "query", "path"}
            )
            detail = f"{location}: {first['msg']}" if location else first["msg"]
        return JSONResponse(status_code=422, content={"detail": detail, "errors": errors})

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(request: Request, exc: Exception):
        logger.exception("Unhandled error on %s %s", request.method, request.url.path)
        return JSONResponse(status_code=500, content={"detail": "Internal server error"})

    # ------------------------------------------------------------- routes
    @app.get("/health", response_model=HealthOut, tags=["health"])
    async def health(request: Request, response: Response) -> HealthOut:
        app_settings: Settings = request.app.state.settings
        cache: CacheService = request.app.state.cache
        db_ok = await ping_db()
        cache_status = await cache.health()
        cache_stats = cache.stats()
        if not db_ok:
            response.status_code = 503
            return HealthOut(
                status="unhealthy",
                database="down",
                cache=cache_status,
                environment=app_settings.environment,
                version=APP_VERSION,
                **cache_stats,
            )
        overall = "degraded" if cache_status == "memory-fallback" else "ok"
        return HealthOut(
            status=overall,
            database="up",
            cache=cache_status,
            environment=app_settings.environment,
            version=APP_VERSION,
            **cache_stats,
        )

    app.include_router(api_router)

    # StaticFiles is mounted last so /api/v1, /health and /docs win matches.
    if FRONTEND_DIR.exists():
        app.mount(
            "/",
            FrontendStaticFiles(directory=str(FRONTEND_DIR), html=True),
            name="frontend",
        )
    return app


app = create_app()


if __name__ == "__main__":  # pragma: no cover
    import uvicorn

    _settings = get_settings()
    uvicorn.run(
        "app.main:app",
        host="0.0.0.0",
        port=_settings.port,
        reload=_settings.debug,
        app_dir=str(BASE_DIR),
    )
