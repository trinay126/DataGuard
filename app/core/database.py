"""Async SQLAlchemy engine, session factory, and lifecycle helpers."""

from collections.abc import AsyncIterator

from sqlalchemy import event, inspect, text
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import get_settings
from app.models.db import Base

settings = get_settings()

_connect_args: dict[str, object] = {}
if settings.database_url.startswith("sqlite"):
    _connect_args["timeout"] = 30

engine = create_async_engine(
    settings.database_url,
    echo=settings.debug,
    pool_pre_ping=True,
    connect_args=_connect_args,
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)


if settings.database_url.startswith("sqlite"):

    @event.listens_for(engine.sync_engine, "connect")
    def _enable_sqlite_foreign_keys(dbapi_connection, connection_record) -> None:
        """SQLite ignores FKs unless enabled per connection."""
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=5000")
        # WAL lets dashboard reads proceed while stream writes are in flight.
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.close()


async def get_db() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency yielding one request-scoped async session."""
    async with AsyncSessionLocal() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


_ADDED_COLUMNS: dict[str, dict[str, str]] = {
    "live_snapshots": {"column_profile": "JSON"},
    "users": {
        "llm_provider": "VARCHAR(24)",
        "llm_model": "VARCHAR(120)",
        "llm_base_url": "VARCHAR(512)",
        "llm_api_key_encrypted": "TEXT",
    },
}


def _ensure_added_columns(sync_conn) -> None:
    """Add columns introduced after a release to pre-existing tables.

    ``create_all`` never alters existing tables, so upgraded local SQLite
    databases need missing columns added explicitly (snapshot profiles are
    backfilled empty; the UI falls back to sampled rows for those).
    """
    inspector = inspect(sync_conn)
    tables = set(inspector.get_table_names())
    for table, columns in _ADDED_COLUMNS.items():
        if table not in tables:
            continue
        existing = {column["name"] for column in inspector.get_columns(table)}
        for name, ddl in columns.items():
            if name not in existing:
                sync_conn.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}"))
    if "live_snapshots" in tables:
        sync_conn.execute(
            text("UPDATE live_snapshots SET column_profile = '[]' WHERE column_profile IS NULL")
        )


async def init_db() -> None:
    """Create all tables when missing; backfill columns added after a release."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.run_sync(_ensure_added_columns)


async def drop_db() -> None:
    """Drop all tables (tests / local reset)."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)


async def ping_db() -> bool:
    """Return True when a trivial query succeeds."""
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False


async def dispose_db() -> None:
    await engine.dispose()
