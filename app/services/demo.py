"""Ephemeral demo workspaces for portfolio/demo deployments.

Each demo login creates a fresh user with a random, unusable password so a
visitor can try DataGuard without signing up and without sharing state with
other visitors. Demo users are identified by their email domain and are
purged after a configurable TTL. No datasets, runs, or alerts are seeded —
the workspace starts empty.
"""

from __future__ import annotations

import asyncio
import secrets
from datetime import UTC, datetime, timedelta

from sqlalchemy import delete
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import hash_password
from app.models.db import User

DEMO_EMAIL_DOMAIN = "demo.dataguard.local"
_DEMO_EMAIL_PREFIX = "demo-"


def is_demo_email(email: str) -> bool:
    """True for accounts created by the one-click demo login."""
    return email.strip().lower().endswith(f"@{DEMO_EMAIL_DOMAIN}")


async def purge_expired_demo_users(
    db: AsyncSession,
    ttl_hours: int,
    *,
    now: datetime | None = None,
) -> int:
    """Delete demo users older than ``ttl_hours`` (cascades their data)."""
    cutoff = (now or datetime.now(UTC)) - timedelta(hours=ttl_hours)
    result = await db.execute(
        delete(User).where(
            User.email.endswith(f"@{DEMO_EMAIL_DOMAIN}"),
            User.created_at < cutoff,
        )
    )
    await db.commit()
    removed = result.rowcount
    return removed if isinstance(removed, int) and removed > 0 else 0


async def create_demo_user(db: AsyncSession) -> User:
    """Create and persist a new demo user with a random password."""
    for _ in range(3):
        email = f"{_DEMO_EMAIL_PREFIX}{secrets.token_hex(4)}@{DEMO_EMAIL_DOMAIN}"
        password = secrets.token_urlsafe(32)
        hashed = await asyncio.to_thread(hash_password, password)
        user = User(email=email, hashed_password=hashed)
        db.add(user)
        try:
            await db.commit()
        except IntegrityError:
            await db.rollback()
            continue
        await db.refresh(user)
        return user
    raise RuntimeError("could not allocate a unique demo account")
