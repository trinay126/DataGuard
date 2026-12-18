"""Password hashing and JWT authentication.

``passlib[bcrypt]`` is the primary hasher (as requested), with direct
``bcrypt`` and stdlib PBKDF2 fallbacks so the app still runs on machines
where passlib's bcrypt backend is unavailable or incompatible. Every stored
hash is self-describing and :func:`verify_password` accepts all formats.
"""

from __future__ import annotations

import base64
import hashlib
import secrets
from datetime import UTC, datetime, timedelta
from functools import lru_cache

import jwt
from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.models.db import User

_PBKDF2_ITERATIONS = 260_000
_BCRYPT_MAX_BYTES = 72

try:  # pragma: no cover - branch depends on the installed environment
    from passlib.context import CryptContext

    _passlib = CryptContext(schemes=["bcrypt"], deprecated="auto")
except Exception:  # pragma: no cover
    _passlib = None

try:  # pragma: no cover
    import bcrypt as _bcrypt
except Exception:  # pragma: no cover
    _bcrypt = None


def _pbkdf2_hash(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, _PBKDF2_ITERATIONS)
    return (
        f"pbkdf2_sha256${_PBKDF2_ITERATIONS}$"
        f"{base64.b64encode(salt).decode()}${base64.b64encode(digest).decode()}"
    )


def _pbkdf2_verify(password: str, stored: str) -> bool:
    try:
        _, iterations, salt_b64, digest_b64 = stored.split("$", 3)
        expected = base64.b64decode(digest_b64)
        actual = hashlib.pbkdf2_hmac(
            "sha256", password.encode(), base64.b64decode(salt_b64), int(iterations)
        )
        return secrets.compare_digest(actual, expected)
    except (ValueError, TypeError):
        return False


def _bcrypt_bytes(password: str) -> bytes:
    # bcrypt only consumes the first 72 bytes. Truncate explicitly instead of
    # letting the backend raise (bcrypt >= 5) or behave differently.
    return password.encode("utf-8")[:_BCRYPT_MAX_BYTES]


def _bcrypt_hash(password: str) -> str | None:
    if _bcrypt is None:
        return None
    try:
        return _bcrypt.hashpw(_bcrypt_bytes(password), _bcrypt.gensalt(rounds=12)).decode()
    except Exception:
        return None


def _bcrypt_verify(password: str, stored: str) -> bool:
    if _bcrypt is None:
        return False
    try:
        return bool(_bcrypt.checkpw(_bcrypt_bytes(password), stored.encode()))
    except Exception:
        return False


def hash_password(password: str) -> str:
    """Hash a plaintext password using bcrypt (passlib first), else PBKDF2."""
    if _passlib is not None:
        try:
            hashed = _passlib.hash(password)
            if hashed:
                return hashed
        except Exception:
            pass
    hashed = _bcrypt_hash(password)
    if hashed:
        return hashed
    return _pbkdf2_hash(password)


def verify_password(password: str, stored: str) -> bool:
    """Verify a password against any hash format this app can produce."""
    if not stored:
        return False
    if stored.startswith("pbkdf2_sha256$"):
        return _pbkdf2_verify(password, stored)
    if stored.startswith(("$2a$", "$2b$", "$2y$")):
        # Registration rejects >72-byte passwords, so a longer login attempt
        # must never be truncated into a match for a 72-byte password.
        if len(password.encode("utf-8")) > _BCRYPT_MAX_BYTES:
            return False
        if _passlib is not None:
            try:
                if _passlib.verify(password, stored):
                    return True
            except Exception:
                pass
        return _bcrypt_verify(password, stored)
    return False


@lru_cache(maxsize=1)
def _timing_dummy_hash() -> str:
    """A valid hash used to keep unknown-account logins timing-similar."""
    return hash_password("dataguard-dummy-password-for-timing-equalization")


def dummy_verify_password(password: str) -> None:
    """Burn a comparable hash verification for unknown accounts."""
    verify_password(password, _timing_dummy_hash())


def create_access_token(subject: str, expires_minutes: int | None = None) -> str:
    """Mint a signed JWT whose ``sub`` is the user UUID."""
    settings = get_settings()
    now = datetime.now(UTC)
    payload = {
        "sub": str(subject),
        "iat": now,
        "exp": now + timedelta(minutes=expires_minutes or settings.jwt_expire_minutes),
        "type": "access",
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> dict:
    """Decode/verify a JWT. Raises ``jwt.PyJWTError`` on failure."""
    settings = get_settings()
    return jwt.decode(
        token,
        settings.jwt_secret,
        algorithms=[settings.jwt_algorithm],
        options={"require": ["exp", "iat", "sub"]},
    )


bearer_scheme = HTTPBearer(auto_error=False, description="JWT from /api/v1/auth/login")

_CREDENTIALS_ERROR = HTTPException(
    status_code=status.HTTP_401_UNAUTHORIZED,
    detail="Invalid or expired authentication token",
    headers={"WWW-Authenticate": "Bearer"},
)


async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    db: AsyncSession = Depends(get_db),
) -> User:
    """Resolve the authenticated user; all data queries are scoped to them."""
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise _CREDENTIALS_ERROR
    try:
        payload = decode_access_token(credentials.credentials)
        if payload.get("type") != "access":
            raise _CREDENTIALS_ERROR
        user_id = str(payload["sub"])
    except HTTPException:
        raise
    except Exception:
        raise _CREDENTIALS_ERROR from None

    user = await db.get(User, user_id)
    if user is None:
        raise _CREDENTIALS_ERROR
    return user
