"""Pytest configuration: isolated SQLite DB + deterministic settings.

Environment variables are set *before* the app modules are imported so the
global async engine, cache, and settings all point at a throwaway database
and never touch a developer's local ``dataguard.db`` or call a real LLM.
"""

import os
import tempfile
from pathlib import Path

_TMP_DIR = Path(tempfile.mkdtemp(prefix="dataguard-tests-"))

os.environ["DATABASE_URL"] = f"sqlite+aiosqlite:///{(_TMP_DIR / 'test.db').as_posix()}"
os.environ["REDIS_URL"] = ""
os.environ["LLM_API_KEY"] = ""
os.environ["WEBHOOK_URL"] = ""
os.environ["JWT_SECRET"] = "test-secret-not-for-production-at-least-32-bytes-long"
os.environ["ENVIRONMENT"] = "test"
os.environ["SLA_HEARTBEAT_SECONDS"] = "3600"
os.environ["LIVE_PULL_TICK_SECONDS"] = "3600"
os.environ["LIVE_STREAM_SCHEDULER_ENABLED"] = "false"
os.environ["RATE_LIMIT_MAX_REQUESTS"] = "1000"
os.environ["RATE_LIMIT_WINDOW_SECONDS"] = "60"

import httpx
import pytest_asyncio

from app.main import app


@pytest_asyncio.fixture
async def client():
    """Fresh HTTP client + app lifespan (tables, heartbeat, cache) per test."""
    app.state.cache.clear_memory()
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as http:
            yield http
