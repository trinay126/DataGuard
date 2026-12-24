"""End-to-end API tests for DataGuard core behavior.

Covers authentication + strict user isolation, all-three-check Polars
validation, optional rules, Parquet ingestion, idempotency keys (cache + DB
fallback), quarantine replay, SLA caching, freshness-breach detection and
deduplication, rate limiting, and the AI contract generator / Copilot tools
with the deterministic local fallback.
"""

from __future__ import annotations

import io
import itertools
import uuid
from datetime import UTC, datetime, timedelta

import polars as pl

from app.main import app
from app.services.sla_worker import check_sla_breaches

_counter = itertools.count(1)

VALID_RULES = {
    "required_columns": ["id", "email", "age"],
    "non_null_columns": ["email"],
    "unique_columns": ["id"],
    "regex_rules": {"email": r"^[^@\s]+@[^@\s]+\.[^@\s]+$"},
    "numeric_ranges": {"age": {"min": 0, "max": 120}},
}

DIRTY_CSV = (
    "id,email,age\n"
    "1,ada@example.com,31\n"
    "2,,44\n"
    "2,grace@example.com,150\n"
    "4,not-an-email,29\n"
    "5,linus@example.com,40\n"
)

CLEAN_CSV = "id,email,age\n1,ada@example.com,31\n2,grace@example.com,36\n3,linus@example.com,40\n"


# --------------------------------------------------------------------- helpers
def unique_email(prefix: str = "user") -> str:
    return f"{prefix}-{next(_counter)}-{uuid.uuid4().hex[:8]}@example.com"


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def csv_file(content: str, name: str = "data.csv") -> dict[str, tuple[str, bytes, str]]:
    return {"file": (name, content.encode("utf-8"), "text/csv")}


def parquet_file(frame: pl.DataFrame, name: str = "data.parquet") -> dict[str, tuple[str, bytes, str]]:
    buffer = io.BytesIO()
    frame.write_parquet(buffer)
    return {"file": (name, buffer.getvalue(), "application/octet-stream")}


async def register(client, email: str | None = None, password: str = "password123"):
    response = await client.post(
        "/api/v1/auth/register",
        json={"email": email or unique_email(), "password": password},
    )
    assert response.status_code == 201, response.text
    return response.json()


async def register_dataset(client, token: str, **overrides) -> dict:
    payload = {
        "name": f"ds-{uuid.uuid4().hex[:8]}",
        "source_type": "upload",
        "sla_interval_minutes": 30,
        "rule_config": VALID_RULES,
    }
    payload.update(overrides)
    response = await client.post(
        "/api/v1/datasets/register", headers=auth(token), json=payload
    )
    assert response.status_code == 201, response.text
    return response.json()


async def ingest(client, token: str, dataset_id: str, files: dict, headers: dict | None = None):
    merged = auth(token)
    if headers:
        merged.update(headers)
    return await client.post(f"/api/v1/ingest/{dataset_id}", headers=merged, files=files)


def checks_by_key(body: dict) -> dict[str, dict]:
    return {item["key"]: item for item in body["checks"]}


def customers_csv(bad_null_rows: int = 0, duplicate_id_rows: int = 0) -> str:
    lines = ["id,email,age"]
    for index in range(1, 101):
        email = f"user{index}@example.com"
        if index <= bad_null_rows:
            email = ""
        row_id = 1 if index > 100 - duplicate_id_rows else index
        lines.append(f"{row_id},{email},{20 + (index % 40)}")
    return "\n".join(lines) + "\n"


# ------------------------------------------------------------------ health/auth
async def test_health_reports_database_and_cache(client):
    response = await client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["database"] == "up"
    assert body["cache"] == "memory"
    assert body["version"]
    assert isinstance(body["cache_hits"], int)
    assert isinstance(body["cache_misses"], int)
    assert isinstance(body["cache_hit_rate_pct"], (int, float))
    assert isinstance(body["cache_avg_hit_latency_ms"], (int, float))
    assert isinstance(body["cache_last_hit_latency_ms"], (int, float))


async def test_cache_stats_track_hits_misses_and_latency():
    from app.core.cache import CacheService

    cache = CacheService()
    cache.clear_memory()
    await cache.set_json("stats-key", {"ok": True}, 60)
    assert await cache.get_json("stats-key") == {"ok": True}
    assert await cache.get_json("stats-key") == {"ok": True}
    assert await cache.get_json("missing-key") is None
    stats = cache.stats()
    assert stats["cache_hits"] == 2
    assert stats["cache_misses"] == 1
    assert stats["cache_hit_rate_pct"] == 66.7
    assert stats["cache_avg_hit_latency_ms"] >= 0
    assert stats["cache_last_hit_latency_ms"] >= 0


async def test_register_login_duplicate_and_unauthorized(client):
    email = unique_email("auth")
    created = await client.post(
        "/api/v1/auth/register", json={"email": email.upper(), "password": "password123"}
    )
    assert created.status_code == 201
    body = created.json()
    assert body["token_type"] == "bearer"
    assert body["user"]["email"] == email
    assert body["access_token"]

    duplicate = await client.post(
        "/api/v1/auth/register", json={"email": email, "password": "password123"}
    )
    assert duplicate.status_code == 409

    weak = await client.post(
        "/api/v1/auth/register", json={"email": unique_email(), "password": "short"}
    )
    assert weak.status_code == 422

    wrong = await client.post(
        "/api/v1/auth/login", json={"email": email, "password": "wrong-password"}
    )
    assert wrong.status_code == 401

    unknown = await client.post(
        "/api/v1/auth/login", json={"email": unique_email(), "password": "password123"}
    )
    assert unknown.status_code == 401

    ok = await client.post(
        "/api/v1/auth/login", json={"email": email, "password": "password123"}
    )
    assert ok.status_code == 200
    assert ok.json()["user"]["id"] == body["user"]["id"]

    # Protected endpoints reject missing/garbage tokens.
    for method, path in [
        ("GET", "/api/v1/datasets"),
        ("GET", "/api/v1/runs"),
        ("GET", "/api/v1/datasets/does-not-exist"),
        ("GET", "/api/v1/sla/status"),
        ("GET", "/api/v1/alerts"),
        ("GET", "/api/v1/quarantine/does-not-exist"),
        ("POST", "/api/v1/ai/chat"),
        ("POST", "/api/v1/ai/generate-contract"),
    ]:
        kwargs = {"json": {"message": "hi"}} if method == "POST" else {}
        missing = await client.request(method, path, **kwargs)
        assert missing.status_code == 401, (method, path, missing.status_code)
        garbage = await client.request(
            method, path, headers=auth("not-a-jwt"), **kwargs
        )
        assert garbage.status_code == 401, (method, path, garbage.status_code)


async def test_bcrypt_72_byte_password_boundary(client):
    email = unique_email("bcrypt")
    at_limit = "a" * 72
    created = await client.post(
        "/api/v1/auth/register", json={"email": email, "password": at_limit}
    )
    assert created.status_code == 201, created.text

    over_limit = await client.post(
        "/api/v1/auth/register",
        json={"email": unique_email("bcrypt"), "password": "a" * 73},
    )
    assert over_limit.status_code == 422

    # Without the byte guard bcrypt would truncate this to the 72-byte password.
    truncated = await client.post(
        "/api/v1/auth/login", json={"email": email, "password": at_limit + "extra"}
    )
    assert truncated.status_code == 401

    exact = await client.post(
        "/api/v1/auth/login", json={"email": email, "password": at_limit}
    )
    assert exact.status_code == 200


async def test_workspace_starts_empty_and_demo_route_is_gone(client):
    session = await register(client)
    token = session["access_token"]
    assert (await client.get("/api/v1/datasets", headers=auth(token))).json() == []
    assert (await client.get("/api/v1/runs", headers=auth(token))).json() == {
        "items": [],
        "total": 0,
        "limit": 50,
        "offset": 0,
    }
    sla = (await client.get("/api/v1/sla/status", headers=auth(token))).json()
    assert sla["total_datasets"] == 0
    assert sla["datasets"] == []
    assert (await client.post("/api/v1/auth/demo-seed")).status_code in {404, 405}


# ------------------------------------------------------------------ demo login
async def test_demo_login_creates_isolated_empty_workspaces(client):
    first = await client.post("/api/v1/auth/demo", json={"system_id": "device-a"})
    assert first.status_code == 201, first.text
    assert first.headers["x-demo-workspace"] == "true"
    assert first.headers["x-demo-ttl-hours"] == "24"
    assert int(first.headers["x-ratelimit-remaining"]) >= 0
    body = first.json()
    assert body["token_type"] == "bearer"
    assert body["access_token"]
    assert body["user"]["is_demo"] is True
    assert body["user"]["email"].startswith("demo-")
    assert body["user"]["email"].endswith("@demo.dataguard.local")

    second = await client.post("/api/v1/auth/demo", json={"system_id": "device-b"})
    assert second.status_code == 201
    second_body = second.json()
    assert second_body["user"]["id"] != body["user"]["id"]
    assert second_body["user"]["email"] != body["user"]["email"]
    assert second_body["user"]["is_demo"] is True

    # The same device (system_id) returns to the SAME saved workspace.
    returning = await client.post("/api/v1/auth/demo", json={"system_id": "device-a"})
    assert returning.status_code == 201
    assert returning.json()["user"]["id"] == body["user"]["id"]
    assert returning.json()["user"]["email"] == body["user"]["email"]

    token_a = body["access_token"]
    token_b = second_body["access_token"]

    # Every demo workspace starts empty: no seeded datasets, runs, alerts, or SLA state.
    for token in (token_a, token_b):
        assert (await client.get("/api/v1/datasets", headers=auth(token))).json() == []
        runs = (await client.get("/api/v1/runs", headers=auth(token))).json()
        assert runs["items"] == [] and runs["total"] == 0
        assert (await client.get("/api/v1/alerts", headers=auth(token))).json() == []
        sla = (await client.get("/api/v1/sla/status", headers=auth(token))).json()
        assert sla["total_datasets"] == 0 and sla["total_runs"] == 0

    # Data created in one demo workspace is invisible to another.
    dataset = await register_dataset(client, token_a)
    assert len((await client.get("/api/v1/datasets", headers=auth(token_a))).json()) == 1
    assert (await client.get("/api/v1/datasets", headers=auth(token_b))).json() == []
    hidden = await client.get(f"/api/v1/datasets/{dataset['id']}", headers=auth(token_b))
    assert hidden.status_code == 404

    # Re-login from device A (new token) still sees device A's saved data.
    relogin = (await client.post("/api/v1/auth/demo", json={"system_id": "device-a"})).json()
    assert relogin["user"]["id"] == body["user"]["id"]
    mine = await client.get("/api/v1/datasets", headers=auth(relogin["access_token"]))
    assert [d["id"] for d in mine.json()] == [dataset["id"]]

    # Normal accounts are not flagged as demo, and the demo domain is reserved.
    normal = await register(client)
    assert normal["user"]["is_demo"] is False
    reserved = await client.post(
        "/api/v1/auth/register",
        json={"email": "reserved@demo.dataguard.local", "password": "password123"},
    )
    assert reserved.status_code == 422


async def test_demo_login_is_rate_limited_per_client(client, monkeypatch):
    monkeypatch.setattr(app.state.settings, "demo_login_max_per_hour", 2)
    # Each new device consumes creation quota; returning devices do not.
    first = await client.post("/api/v1/auth/demo", json={"system_id": "rl-a"})
    second = await client.post("/api/v1/auth/demo", json={"system_id": "rl-b"})
    assert first.status_code == 201
    assert second.status_code == 201
    assert first.headers["x-ratelimit-remaining"] == "1"
    assert second.headers["x-ratelimit-remaining"] == "0"

    again = await client.post("/api/v1/auth/demo", json={"system_id": "rl-a"})
    assert again.status_code == 201
    assert again.json()["user"]["id"] == first.json()["user"]["id"]

    blocked = await client.post("/api/v1/auth/demo", json={"system_id": "rl-c"})
    assert blocked.status_code == 429
    assert "demo" in blocked.json()["detail"].lower()
    assert int(blocked.headers["retry-after"]) >= 1


async def test_demo_login_can_be_disabled(client, monkeypatch):
    monkeypatch.setattr(app.state.settings, "demo_login_enabled", False)
    response = await client.post("/api/v1/auth/demo")
    assert response.status_code == 404
    assert response.json()["detail"] == "demo login is disabled"


async def test_expired_demo_workspaces_are_purged_and_regular_accounts_kept(client):
    from sqlalchemy import select, update

    from app.core.database import AsyncSessionLocal
    from app.models.db import Dataset, User
    from app.services.demo import is_demo_email

    demo = (await client.post("/api/v1/auth/demo")).json()
    assert is_demo_email(demo["user"]["email"])
    assert not is_demo_email("someone@example.com")

    dataset = await register_dataset(client, demo["access_token"])
    normal = await register(client)
    old = datetime.now(UTC) - timedelta(hours=48)
    async with AsyncSessionLocal() as db:
        for email in (demo["user"]["email"], normal["user"]["email"]):
            await db.execute(
                update(User).where(User.email == email).values(created_at=old)
            )
        await db.commit()

    # A new demo login opportunistically purges expired demo users (and cascades their data).
    fresh = await client.post("/api/v1/auth/demo")
    assert fresh.status_code == 201

    assert (
        await client.get("/api/v1/datasets", headers=auth(demo["access_token"]))
    ).status_code == 401
    async with AsyncSessionLocal() as db:
        assert await db.get(Dataset, dataset["id"]) is None
        kept = (
            await db.execute(select(User).where(User.id == normal["user"]["id"]))
        ).scalar_one_or_none()
        assert kept is not None
    assert (
        await client.get("/api/v1/datasets", headers=auth(normal["access_token"]))
    ).status_code == 200
    assert (
        await client.get("/api/v1/datasets", headers=auth(fresh.json()["access_token"]))
    ).status_code == 200


async def test_password_is_hashed_not_stored_plaintext(client):
    from sqlalchemy import select

    from app.core.database import AsyncSessionLocal
    from app.models.db import User

    email = unique_email("hash")
    await register(client, email=email, password="password123")
    async with AsyncSessionLocal() as db:
        user = (await db.execute(select(User).where(User.email == email))).scalar_one()
    assert user.hashed_password != "password123"
    assert "password123" not in user.hashed_password
    assert user.hashed_password.startswith(("$2a$", "$2b$", "$2y$", "pbkdf2_sha256$"))


# ---------------------------------------------------------------- validation
async def test_every_run_evaluates_all_three_checks(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token)

    clean = await ingest(client, token, dataset["id"], csv_file(CLEAN_CSV))
    assert clean.status_code == 201, clean.text
    clean_body = clean.json()
    assert clean_body["status"] == "PASSED"
    assert clean_body["total_rows"] == 3
    assert clean_body["valid_rows"] == 3
    assert clean_body["invalid_rows"] == 0
    assert clean_body["quarantined_rows"] == 0
    assert clean_body["execution_ms"] >= 0
    assert clean_body["failure_summary"] == {}
    assert [c["key"] for c in clean_body["checks"]] == ["strict", "balanced", "baseline"]
    assert [c["name"] for c in clean_body["checks"]] == ["Strict", "Balanced", "Baseline"]
    assert all(c["status"] == "PASSED" for c in clean_body["checks"])

    dirty = await ingest(client, token, dataset["id"], csv_file(DIRTY_CSV))
    assert dirty.status_code == 201, dirty.text
    body = dirty.json()
    assert body["status"] == "BLOCKED"
    assert body["total_rows"] == 5
    assert body["valid_rows"] == 2
    assert body["invalid_rows"] == 3
    assert body["quarantined_rows"] == 3
    assert body["failure_summary"] == {
        "NOT_NULL(email)": 1,
        "UNIQUE(id)": 2,
        "REGEX(email)": 1,
        "RANGE(age)": 1,
    }
    checks = checks_by_key(body)
    assert checks["strict"]["status"] == "BLOCKED"
    assert checks["strict"]["invalid_rows"] == 3
    assert checks["strict"]["valid_rows"] == 2
    assert checks["strict"]["soft_failures"] == 2
    assert checks["strict"]["hard_failures"] == 3
    assert checks["strict"]["failure_summary"] == body["failure_summary"]
    assert checks["balanced"]["status"] == "BLOCKED"
    assert checks["balanced"]["failure_summary"] == body["failure_summary"]
    assert checks["baseline"]["status"] == "PASSED"
    assert checks["baseline"]["invalid_rows"] == 0
    assert checks["baseline"]["valid_rows"] == 5
    assert checks["baseline"]["failure_summary"] == {}
    assert "description" in checks["baseline"] and checks["baseline"]["description"]

    quarantine = await client.get(
        f"/api/v1/quarantine/{dataset['id']}", headers=auth(token)
    )
    assert quarantine.status_code == 200
    page = quarantine.json()
    assert page["total"] == 3
    rows = page["items"]
    assert [row["row_number"] for row in rows] == [3, 4, 5]
    assert rows[0]["failure_reason"] == "NOT_NULL(email); UNIQUE(id)"
    assert rows[0]["raw_data"] == {"id": "2", "email": None, "age": "44"}
    assert rows[1]["failure_reason"] == "UNIQUE(id); RANGE(age)"
    assert rows[2]["failure_reason"] == "REGEX(email)"
    assert all(row["replayed"] is False for row in rows)
    assert all(row["run_id"] == body["id"] for row in rows)

    # BLOCKED run created a QUALITY_FAIL alert.
    alerts = (await client.get("/api/v1/alerts", headers=auth(token))).json()
    quality = [a for a in alerts if a["alert_type"] == "QUALITY_FAIL"]
    assert len(quality) == 1
    assert quality[0]["dataset_id"] == dataset["id"]
    assert quality[0]["resolved"] is False
    assert "BLOCKED" in quality[0]["message"]
    assert "NOT_NULL(email)" in quality[0]["message"]
    assert "Strict BLOCKED" in quality[0]["message"]
    assert "Balanced BLOCKED" in quality[0]["message"]
    assert "Baseline PASSED" in quality[0]["message"]
    assert len(alerts) == 1  # the clean run was silent

    listed = (await client.get("/api/v1/datasets", headers=auth(token))).json()
    assert listed[0]["latest_run_status"] == "BLOCKED"
    assert [c["key"] for c in listed[0]["latest_checks"]] == [
        "strict",
        "balanced",
        "baseline",
    ]
    assert "tier" not in listed[0]
    sla = (await client.get("/api/v1/sla/status", headers=auth(token))).json()
    assert sla["total_datasets"] == 1
    assert sla["active_breaches"] == 1
    assert sla["blocked_runs"] == 1
    assert sla["total_runs"] == 2
    assert sla["compliance_pct"] == 0.0
    assert sla["check_metrics"]["strict"]["blocked"] == 1
    assert sla["check_metrics"]["balanced"]["blocked"] == 1
    assert sla["check_metrics"]["baseline"]["passed"] == 1


async def test_missing_required_columns_blocks_all_three_checks(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token)
    response = await ingest(client, token, dataset["id"], csv_file("id,email\n1,a@example.com\n"))
    assert response.status_code == 201
    body = response.json()
    assert body["status"] == "BLOCKED"
    checks = checks_by_key(body)
    for key in ("strict", "balanced", "baseline"):
        assert checks[key]["status"] == "BLOCKED"
        assert any(
            tag.startswith("SCHEMA(missing: age)")
            for tag in checks[key]["failure_summary"]
        )
    assert body["invalid_rows"] == body["total_rows"] == 1
    assert body["quarantined_rows"] == 1
    assert body["quarantine_truncated"] is False


async def test_balanced_gate_tolerates_two_percent_soft_failures(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token)

    # 2 / 100 soft failures = exactly 2% -> overall WARNED; Strict blocks.
    warned = await ingest(client, token, dataset["id"], csv_file(customers_csv(bad_null_rows=2)))
    assert warned.status_code == 201, warned.text
    body = warned.json()
    assert body["status"] == "WARNED"
    assert body["total_rows"] == 100
    assert body["valid_rows"] == 98
    assert body["invalid_rows"] == 2
    assert body["quarantined_rows"] == 2
    assert body["failure_summary"] == {"NOT_NULL(email)": 2}
    checks = checks_by_key(body)
    assert checks["strict"]["status"] == "BLOCKED"
    assert checks["balanced"]["status"] == "WARNED"
    assert checks["baseline"]["status"] == "PASSED"

    alerts = (await client.get("/api/v1/alerts", headers=auth(token))).json()
    assert len(alerts) == 1
    assert alerts[0]["alert_type"] == "QUALITY_FAIL"
    assert "WARNED" in alerts[0]["message"]
    assert "non-blocking" in alerts[0]["message"]
    assert "Balanced WARNED" in alerts[0]["message"]

    # 3 / 100 soft failures = 3% > 2% -> Balanced blocks, so overall BLOCKED.
    blocked = await ingest(client, token, dataset["id"], csv_file(customers_csv(bad_null_rows=3)))
    assert blocked.status_code == 201
    blocked_body = blocked.json()
    assert blocked_body["status"] == "BLOCKED"
    assert blocked_body["invalid_rows"] == 3
    blocked_checks = checks_by_key(blocked_body)
    assert blocked_checks["strict"]["status"] == "BLOCKED"
    assert blocked_checks["balanced"]["status"] == "BLOCKED"
    assert blocked_checks["baseline"]["status"] == "PASSED"

    # 1 hard failure (duplicate id) -> BLOCKED regardless of threshold.
    hard = await ingest(client, token, dataset["id"], csv_file(customers_csv(duplicate_id_rows=1)))
    assert hard.status_code == 201
    hard_body = hard.json()
    assert hard_body["status"] == "BLOCKED"
    assert hard_body["failure_summary"]["UNIQUE(id)"] == 2
    hard_checks = checks_by_key(hard_body)
    assert hard_checks["balanced"]["status"] == "BLOCKED"
    assert hard_checks["baseline"]["status"] == "PASSED"


async def test_clean_file_passes_without_alert(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token)
    response = await ingest(client, token, dataset["id"], csv_file(customers_csv()))
    assert response.status_code == 201
    body = response.json()
    assert body["status"] == "PASSED"
    assert body["valid_rows"] == 100
    assert body["invalid_rows"] == 0
    assert all(check["status"] == "PASSED" for check in body["checks"])
    alerts = (await client.get("/api/v1/alerts", headers=auth(token))).json()
    assert alerts == []


async def test_rules_are_optional_and_empty_files_are_blocked(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token, rule_config={})
    assert dataset["rule_config"] == {
        "required_columns": [],
        "non_null_columns": [],
        "unique_columns": [],
        "regex_rules": {},
        "numeric_ranges": {},
    }

    # Without rules, any non-empty file passes all three checks.
    response = await ingest(client, token, dataset["id"], csv_file(DIRTY_CSV))
    assert response.status_code == 201
    body = response.json()
    assert body["status"] == "PASSED"
    assert body["invalid_rows"] == 0
    assert body["quarantined_rows"] == 0
    assert all(check["status"] == "PASSED" for check in body["checks"])

    # Header-only file -> zero rows -> all three checks block.
    header_only = await ingest(client, token, dataset["id"], csv_file("a,b\n"))
    assert header_only.status_code == 201
    header_body = header_only.json()
    assert header_body["status"] == "BLOCKED"
    assert header_body["total_rows"] == 0
    assert header_body["quarantined_rows"] == 0
    assert "ROW_COUNT(0)" in header_body["failure_summary"]
    for check in header_body["checks"]:
        assert check["status"] == "BLOCKED"
        assert "ROW_COUNT(0)" in check["failure_summary"]


async def test_parquet_ingest_uses_same_rules_and_checks(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token)

    dirty_frame = pl.DataFrame(
        {
            "id": [1, 2, 2],
            "email": ["ada@example.com", None, "grace@example.com"],
            "age": [31, 44, 150],
        }
    )
    dirty = await ingest(client, token, dataset["id"], parquet_file(dirty_frame))
    assert dirty.status_code == 201, dirty.text
    body = dirty.json()
    assert body["status"] == "BLOCKED"
    assert body["total_rows"] == 3
    assert body["invalid_rows"] == 2
    assert body["failure_summary"] == {
        "NOT_NULL(email)": 1,
        "UNIQUE(id)": 2,
        "RANGE(age)": 1,
    }
    checks = checks_by_key(body)
    assert checks["strict"]["status"] == "BLOCKED"
    assert checks["balanced"]["status"] == "BLOCKED"
    assert checks["baseline"]["status"] == "PASSED"
    quarantine = await client.get(
        f"/api/v1/quarantine/{dataset['id']}", headers=auth(token)
    )
    rows = quarantine.json()["items"]
    assert len(rows) == 2
    assert rows[0]["failure_reason"] == "NOT_NULL(email); UNIQUE(id)"
    assert rows[0]["raw_data"] == {"id": "2", "email": None, "age": "44"}

    clean_frame = pl.DataFrame(
        {
            "id": [1, 2, 3],
            "email": ["ada@example.com", "grace@example.com", "linus@example.com"],
            "age": [31, 36, 40],
        }
    )
    clean = await ingest(client, token, dataset["id"], parquet_file(clean_frame))
    assert clean.status_code == 201
    assert clean.json()["status"] == "PASSED"


# ----------------------------------------------------------- idempotency keys
async def test_idempotency_key_replays_without_double_counting(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token)
    other = await register_dataset(client, token)

    first = await ingest(
        client, token, dataset["id"], csv_file(DIRTY_CSV), {"X-Idempotency-Key": "batch-001"}
    )
    assert first.status_code == 201
    assert first.headers.get("x-idempotency-replayed") == "false"
    first_body = first.json()
    assert first_body["idempotent_replay"] is False
    assert first_body["idempotency_key"] == "batch-001"

    # Same key + same dataset -> cached replay (HTTP 200), identical run id.
    replay = await ingest(
        client, token, dataset["id"], csv_file(DIRTY_CSV), {"X-Idempotency-Key": "batch-001"}
    )
    assert replay.status_code == 200
    assert replay.headers.get("x-idempotency-replayed") == "true"
    replay_body = replay.json()
    assert replay_body["id"] == first_body["id"]
    assert replay_body["idempotent_replay"] is True
    assert replay_body["status"] == "BLOCKED"
    assert replay_body["failure_summary"] == first_body["failure_summary"]
    assert replay_body["checks"] == first_body["checks"]

    # No new run, no new quarantine rows, no new alert.
    sla = (await client.get("/api/v1/sla/status", headers=auth(token))).json()
    assert sla["total_runs"] == 1
    quarantine = (
        await client.get(f"/api/v1/quarantine/{dataset['id']}", headers=auth(token))
    ).json()
    assert quarantine["total"] == 3
    alerts = (await client.get("/api/v1/alerts", headers=auth(token))).json()
    assert len(alerts) == 1

    # After the cache is flushed, the DB row still answers the replay.
    app.state.cache.clear_memory()
    db_replay = await ingest(
        client, token, dataset["id"], csv_file(DIRTY_CSV), {"X-Idempotency-Key": "batch-001"}
    )
    assert db_replay.status_code == 200
    assert db_replay.headers.get("x-idempotency-replayed") == "true"
    assert db_replay.json()["id"] == first_body["id"]
    assert db_replay.json()["idempotent_replay"] is True
    assert db_replay.json()["checks"] == first_body["checks"]
    sla_after = (await client.get("/api/v1/sla/status", headers=auth(token))).json()
    assert sla_after["total_runs"] == 1

    # The same client key is namespaced per dataset, so it is independent there.
    other_run = await ingest(
        client, token, other["id"], csv_file(CLEAN_CSV), {"X-Idempotency-Key": "batch-001"}
    )
    assert other_run.status_code == 201
    assert other_run.json()["id"] != first_body["id"]
    assert other_run.json()["idempotent_replay"] is False

    # A different key on the original dataset creates a new run.
    second = await ingest(
        client, token, dataset["id"], csv_file(CLEAN_CSV), {"X-Idempotency-Key": "batch-002"}
    )
    assert second.status_code == 201
    assert second.json()["id"] != first_body["id"]
    sla_final = (await client.get("/api/v1/sla/status", headers=auth(token))).json()
    assert sla_final["total_runs"] == 3


async def test_upload_and_contract_validation_errors(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token)

    bad_ext = await ingest(client, token, dataset["id"], {"file": ("data.txt", b"id\n1\n", "text/plain")})
    assert bad_ext.status_code == 422

    empty = await ingest(client, token, dataset["id"], csv_file(""))
    assert empty.status_code == 422

    blank_key = await ingest(
        client, token, dataset["id"], csv_file(CLEAN_CSV), {"X-Idempotency-Key": "   "}
    )
    assert blank_key.status_code == 422

    long_key = await ingest(
        client, token, dataset["id"], csv_file(CLEAN_CSV), {"X-Idempotency-Key": "k" * 200}
    )
    assert long_key.status_code == 422

    unknown_dataset = await ingest(client, token, "no-such-dataset", csv_file(CLEAN_CSV))
    assert unknown_dataset.status_code == 404

    # Contract validation failures.
    lookahead = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={
            "name": f"bad-regex-{uuid.uuid4().hex[:6]}",
            "rule_config": {"regex_rules": {"email": r"^(?=.*@).+$"}},
        },
    )
    assert lookahead.status_code == 422

    inverted = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={
            "name": f"bad-range-{uuid.uuid4().hex[:6]}",
            "rule_config": {"numeric_ranges": {"age": {"min": 10, "max": 5}}},
        },
    )
    assert inverted.status_code == 422

    empty_bounds = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={
            "name": f"empty-range-{uuid.uuid4().hex[:6]}",
            "rule_config": {"numeric_ranges": {"age": {}}},
        },
    )
    assert empty_bounds.status_code == 422

    # Columns referenced by rules are auto-added to required_columns.
    auto_required = await register_dataset(
        client,
        token,
        name=f"auto-{uuid.uuid4().hex[:6]}",
        rule_config={"non_null_columns": ["email"], "unique_columns": ["id"]},
    )
    assert auto_required["rule_config"]["required_columns"] == ["email", "id"]

    duplicate_name = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={"name": dataset["name"], "rule_config": VALID_RULES},
    )
    assert duplicate_name.status_code == 409


# -------------------------------------------------------- isolation + replay
async def test_strict_user_isolation_across_every_resource(client):
    alice = await register(client, email=unique_email("alice"))
    bob = await register(client, email=unique_email("bob"))
    alice_token = alice["access_token"]
    bob_token = bob["access_token"]

    dataset = await register_dataset(client, alice_token, name=f"alice-{uuid.uuid4().hex[:6]}")
    run = (await ingest(client, alice_token, dataset["id"], csv_file(DIRTY_CSV))).json()
    quarantine = (
        await client.get(f"/api/v1/quarantine/{dataset['id']}", headers=auth(alice_token))
    ).json()
    row_id = quarantine["items"][0]["id"]
    alert_id = (await client.get("/api/v1/alerts", headers=auth(alice_token))).json()[0]["id"]

    # Bob sees none of Alice's data.
    assert (await client.get("/api/v1/datasets", headers=auth(bob_token))).json() == []
    bob_runs = (await client.get("/api/v1/runs", headers=auth(bob_token))).json()
    assert bob_runs["total"] == 0
    assert bob_runs["items"] == []
    bob_sla = (await client.get("/api/v1/sla/status", headers=auth(bob_token))).json()
    assert bob_sla["total_datasets"] == 0
    assert bob_sla["unresolved_alerts"] == 0
    assert bob_sla["datasets"] == []
    assert (await client.get("/api/v1/alerts", headers=auth(bob_token))).json() == []

    # Bob cannot read or mutate Alice's resources by ID.
    assert (await client.get(f"/api/v1/datasets/{dataset['id']}", headers=auth(bob_token))).status_code == 404
    assert (await client.get(f"/api/v1/runs?dataset_id={dataset['id']}", headers=auth(bob_token))).status_code == 404
    assert (
        await client.patch(
            f"/api/v1/datasets/{dataset['id']}",
            headers=auth(bob_token),
            json={"name": "stolen"},
        )
    ).status_code == 404
    assert (await client.delete(f"/api/v1/datasets/{dataset['id']}", headers=auth(bob_token))).status_code == 404
    assert (await client.post(f"/api/v1/datasets/{dataset['id']}/pull", headers=auth(bob_token))).status_code == 404
    assert (await client.get(f"/api/v1/quarantine/{dataset['id']}", headers=auth(bob_token))).status_code == 404
    assert (await ingest(client, bob_token, dataset["id"], csv_file(CLEAN_CSV))).status_code == 404
    assert (
        await client.post(f"/api/v1/quarantine/{row_id}/replay", headers=auth(bob_token))
    ).status_code == 404
    assert (
        await client.patch(f"/api/v1/alerts/{alert_id}/resolve", headers=auth(bob_token))
    ).status_code == 404

    # Bob's Copilot is scoped to Bob: no Alice dataset names or numbers leak.
    bob_chat = await client.post(
        "/api/v1/ai/chat",
        headers=auth(bob_token),
        json={"message": "Why did anything fail? Show failed runs and quarantine samples."},
    )
    assert bob_chat.status_code == 200
    bob_body = bob_chat.json()
    assert dataset["name"] not in bob_body["answer"]
    # AI-only chat: with no key configured it answers unavailable (no local
    # engine, no tool calls, nothing scoped leaking through).
    assert bob_body["source"] == "unavailable"
    assert bob_body["tools_used"] == []
    assert "AI Copilot is not configured" in bob_body["answer"]

    # Alice's state is untouched and she can replay her own row.
    alice_alerts = (await client.get("/api/v1/alerts", headers=auth(alice_token))).json()
    assert len(alice_alerts) == 1
    assert alice_alerts[0]["resolved"] is False
    assert alice_alerts[0]["id"] == alert_id
    replay = await client.post(f"/api/v1/quarantine/{row_id}/replay", headers=auth(alice_token))
    assert replay.status_code == 200
    assert replay.json()["replayed"] is True
    assert replay.json()["run_status"] == run["status"]

    # Replaying again is idempotent; unknown rows are 404.
    again = await client.post(f"/api/v1/quarantine/{row_id}/replay", headers=auth(alice_token))
    assert again.status_code == 200
    assert again.json()["replayed"] is True
    missing = await client.post("/api/v1/quarantine/nope/replay", headers=auth(alice_token))
    assert missing.status_code == 404


# ------------------------------------------------------- SLA cache + alerts
async def test_sla_cache_hit_miss_and_alert_resolution(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token)

    first = await client.get("/api/v1/sla/status", headers=auth(token))
    assert first.status_code == 200
    assert first.headers.get("x-cache") == "MISS"
    second = await client.get("/api/v1/sla/status", headers=auth(token))
    assert second.headers.get("x-cache") == "HIT"
    assert second.json()["generated_at"] == first.json()["generated_at"]

    # An ingest invalidates the cache.
    await ingest(client, token, dataset["id"], csv_file(DIRTY_CSV))
    after_ingest = await client.get("/api/v1/sla/status", headers=auth(token))
    assert after_ingest.headers.get("x-cache") == "MISS"
    assert after_ingest.json()["unresolved_alerts"] == 1
    assert after_ingest.json()["blocked_runs"] == 1

    alerts = (await client.get("/api/v1/alerts?resolved=false", headers=auth(token))).json()
    assert len(alerts) == 1
    alert = alerts[0]
    assert alert["dataset_name"] == dataset["name"]
    assert alert["alert_type"] == "QUALITY_FAIL"

    resolved = await client.patch(
        f"/api/v1/alerts/{alert['id']}/resolve", headers=auth(token)
    )
    assert resolved.status_code == 200
    assert resolved.json()["resolved"] is True

    # Resolving an alert also invalidates the cached SLA payload.
    refreshed = await client.get("/api/v1/sla/status", headers=auth(token))
    assert refreshed.headers.get("x-cache") == "MISS"
    assert refreshed.json()["unresolved_alerts"] == 0

    open_alerts = (await client.get("/api/v1/alerts?resolved=false", headers=auth(token))).json()
    assert open_alerts == []
    resolved_alerts = (await client.get("/api/v1/alerts?resolved=true", headers=auth(token))).json()
    assert [item["id"] for item in resolved_alerts] == [alert["id"]]

    assert (
        await client.patch("/api/v1/alerts/unknown-id/resolve", headers=auth(token))
    ).status_code == 404


# ------------------------------------------------------------- SLA heartbeat
async def test_sla_breach_detection_is_state_tracked_and_deduplicated(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(
        client, token, name=f"heartbeat-{uuid.uuid4().hex[:6]}", sla_interval_minutes=1
    )

    fresh = await ingest(client, token, dataset["id"], csv_file(customers_csv()))
    assert fresh.status_code == 201
    assert fresh.json()["status"] == "PASSED"

    now = datetime.now(UTC)
    not_due = await check_sla_breaches(now=now)
    assert dataset["id"] not in {item["dataset_id"] for item in not_due}

    future = now + timedelta(minutes=5)
    first = await check_sla_breaches(now=future)
    mine = [item for item in first if item["dataset_id"] == dataset["id"]]
    assert len(mine) == 1
    assert "Freshness SLA breached" in mine[0]["message"]
    assert "interval is 1 min" in mine[0]["message"]
    assert "upload source" in mine[0]["message"]

    # Second sweep: flag already flipped -> no duplicate alert.
    second = await check_sla_breaches(now=future)
    assert dataset["id"] not in {item["dataset_id"] for item in second}

    listed = (await client.get("/api/v1/datasets", headers=auth(token))).json()
    assert listed[0]["is_sla_breached"] is True
    alerts = (await client.get("/api/v1/alerts", headers=auth(token))).json()
    freshness = [
        alert
        for alert in alerts
        if alert["dataset_id"] == dataset["id"] and alert["alert_type"] == "FRESHNESS_BREACH"
    ]
    assert len(freshness) == 1
    assert freshness[0]["resolved"] is False

    sla = (await client.get("/api/v1/sla/status", headers=auth(token))).json()
    assert sla["active_breaches"] == 1
    assert sla["datasets"][0]["is_sla_breached"] is True
    assert sla["datasets"][0]["breached"] is True
    assert sla["datasets"][0]["source_type"] == "upload"
    assert sla["check_metrics"]["balanced"]["passed"] == 1

    # A fresh upload resets the breach and auto-resolves the freshness alert.
    recovered = await ingest(client, token, dataset["id"], csv_file(customers_csv()))
    assert recovered.status_code == 201
    listed = (await client.get("/api/v1/datasets", headers=auth(token))).json()
    assert listed[0]["is_sla_breached"] is False
    alerts = (await client.get("/api/v1/alerts", headers=auth(token))).json()
    freshness = [a for a in alerts if a["alert_type"] == "FRESHNESS_BREACH"]
    assert len(freshness) == 1
    assert freshness[0]["resolved"] is True
    sla = (await client.get("/api/v1/sla/status", headers=auth(token))).json()
    assert sla["active_breaches"] == 0
    assert sla["compliance_pct"] == 100.0


# ---------------------------------------------------------------- rate limits
async def test_ingest_rate_limit_returns_429_with_retry_after(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(
        client,
        token,
        name=f"ratelimit-{uuid.uuid4().hex[:6]}",
        rule_config={"required_columns": ["id"]},
    )

    settings = app.state.settings
    old_max = settings.rate_limit_max_requests
    old_window = settings.rate_limit_window_seconds
    settings.rate_limit_max_requests = 2
    settings.rate_limit_window_seconds = 60
    app.state.cache.clear_memory()
    try:
        for _ in range(2):
            ok = await ingest(client, token, dataset["id"], csv_file("id\n1\n2\n"))
            assert ok.status_code == 201
        limited = await ingest(client, token, dataset["id"], csv_file("id\n1\n2\n"))
        assert limited.status_code == 429
        assert int(limited.headers["retry-after"]) >= 1
        assert limited.headers["x-ratelimit-remaining"] == "0"
        assert "rate limit" in limited.json()["detail"].lower()
    finally:
        settings.rate_limit_max_requests = old_max
        settings.rate_limit_window_seconds = old_window
        app.state.cache.clear_memory()


# ----------------------------------------------------------------------- AI
async def test_ai_generate_contract_rule_based_fallback(client):
    session = await register(client)
    token = session["access_token"]

    response = await client.post(
        "/api/v1/ai/generate-contract",
        headers=auth(token),
        json={
            "description": (
                "Required columns id, email, age; email must be valid and not null; "
                "age between 0 and 120; id must be unique."
            )
        },
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["source"] == "rules"
    config = body["rule_config"]
    assert config["required_columns"] == ["id", "email", "age"]
    assert config["non_null_columns"] == ["email"]
    assert config["unique_columns"] == ["id"]
    assert config["regex_rules"]["email"] == r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
    assert config["numeric_ranges"]["age"] == {"min": 0.0, "max": 120.0}
    assert "email" in body["explanation"]

    pattern_response = await client.post(
        "/api/v1/ai/generate-contract",
        headers=auth(token),
        json={
            "description": (
                "Columns order_id, status, amount. order_id must match ^ORD-[0-9]{4,6}$ "
                "and be unique; status matches pattern \"^(paid|pending|refunded)$\"; "
                "amount must be positive."
            )
        },
    )
    assert pattern_response.status_code == 200, pattern_response.text
    pattern_config = pattern_response.json()["rule_config"]
    assert pattern_config["regex_rules"]["order_id"] == r"^ORD-[0-9]{4,6}$"
    assert pattern_config["regex_rules"]["status"] == "^(paid|pending|refunded)$"
    assert pattern_config["unique_columns"] == ["order_id"]
    assert pattern_config["numeric_ranges"]["amount"] == {"min": 0.0, "max": None}

    unparseable = await client.post(
        "/api/v1/ai/generate-contract",
        headers=auth(token),
        json={"description": "please make it good somehow"},
    )
    assert unparseable.status_code == 422
    assert "detail" in unparseable.json()


async def test_ai_chat_without_key_is_unavailable_ai_only(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token, name=f"orders-{uuid.uuid4().hex[:6]}")
    await ingest(client, token, dataset["id"], csv_file(DIRTY_CSV))

    summary = await client.post(
        "/api/v1/ai/chat", headers=auth(token), json={"message": "Summarize my SLA status."}
    )
    assert summary.status_code == 200, summary.text
    summary_body = summary.json()
    # Copilot chat is AI-only: with no key configured it must not fall back
    # to the local rules engine, even though the dataset has data to report.
    assert summary_body["source"] == "unavailable"
    assert summary_body["tools_used"] == []
    assert "AI Copilot is not configured" in summary_body["answer"]
    assert "AI settings" in summary_body["answer"]

    root_cause = await client.post(
        "/api/v1/ai/chat",
        headers=auth(token),
        json={"message": "Why did my dataset fail? Show the root cause and quarantined samples."},
    )
    assert root_cause.status_code == 200
    body = root_cause.json()
    assert body["source"] == "unavailable"
    assert body["tools_used"] == []
    assert "does not fall back to the local rules engine" in body["answer"]
