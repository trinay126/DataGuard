"""Ephemeral demo workspaces for portfolio/demo deployments.

A demo login maps to a *stable* identity — the browser's persistent
per-device ``system_id`` when the UI sends one, otherwise the client IP —
hashed into a deterministic demo email. The same visitor therefore returns
to the same workspace with datasets/runs/alerts intact (until the TTL purge
deletes it), while different devices/IPs stay isolated from each other.
Demo users are identified by their email domain, get a random unusable
password, and are purged after a configurable TTL. No demo data is seeded —
a first-time workspace starts empty.
"""

from __future__ import annotations

import asyncio
import hashlib
import secrets
from datetime import UTC, datetime, timedelta

from sqlalchemy import delete, select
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


def demo_email_for_identity(identity: str) -> str:
    """Map a stable demo identity (system_id or client IP) to its demo email.

    Hashing keeps raw IPs/device ids out of the stored email while making
    the mapping deterministic: the same identity always resolves to the
    same demo account until that account is purged by TTL.
    """
    digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
    return f"{_DEMO_EMAIL_PREFIX}{digest}@{DEMO_EMAIL_DOMAIN}"


async def get_demo_user(db: AsyncSession, email: str) -> User | None:
    """Return the existing demo user for ``email``, if any."""
    return (
        await db.execute(select(User).where(User.email == email))
    ).scalar_one_or_none()


async def create_demo_user(db: AsyncSession, email: str | None = None) -> User:
    """Create and persist a demo user with a random password.

    With ``email`` unset a random address is allocated; with a deterministic
    demo email (see :func:`demo_email_for_identity`) a concurrent create of
    the same identity resolves to the already-existing account.
    """
    for _ in range(3):
        address = email or f"{_DEMO_EMAIL_PREFIX}{secrets.token_hex(4)}@{DEMO_EMAIL_DOMAIN}"
        password = secrets.token_urlsafe(32)
        hashed = await asyncio.to_thread(hash_password, password)
        user = User(email=address, hashed_password=hashed)
        db.add(user)
        try:
            await db.commit()
        except IntegrityError:
            await db.rollback()
            if email:
                existing = await get_demo_user(db, email)
                if existing is not None:
                    return existing
            continue
        await db.refresh(user)
        return user
    raise RuntimeError("could not allocate a unique demo account")
