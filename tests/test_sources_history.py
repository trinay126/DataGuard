"""Tests for dataset sources, history, settings, and per-dataset scoping.

Covers:
- source configuration validation and secret masking (Live data API),
- S3 trigger token auth + event ingest,
- Live data API pull against a local HTTP server,
- dataset PATCH (settings, rules, source) and DELETE cascade,
- global + per-dataset run history with filters and pagination,
- per-dataset detail counts, scoped Copilot, and filtered alerts/quarantine.
"""

from __future__ import annotations

import csv
import itertools
import json
import threading
import uuid
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from app.services.ingestion import apply_retention_for_all
from app.services.live_scheduler import run_stream_cycle
from app.services.sources import json_records_to_csv

_counter = itertools.count(1)

VALID_RULES = {
    "required_columns": ["id", "email", "age"],
    "non_null_columns": ["email"],
    "unique_columns": ["id"],
    "regex_rules": {"email": r"^[^@\s]+@[^@\s]+\.[^@\s]+$"},
    "numeric_ranges": {"age": {"min": 0, "max": 120}},
}

CLEAN_CSV = "id,email,age\n1,ada@example.com,31\n2,grace@example.com,36\n3,linus@example.com,40\n"

DIRTY_CSV = (
    "id,email,age\n"
    "1,ada@example.com,31\n"
    "2,,44\n"
    "2,grace@example.com,150\n"
    "4,not-an-email,29\n"
    "5,linus@example.com,40\n"
)


def unique_email(prefix: str = "src") -> str:
    return f"{prefix}-{next(_counter)}-{uuid.uuid4().hex[:8]}@example.com"


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def csv_file(content: str, name: str = "data.csv") -> dict[str, tuple[str, bytes, str]]:
    return {"file": (name, content.encode("utf-8"), "text/csv")}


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


# ------------------------------------------------------------------ local HTTP
class _SourceServer:
    """Tiny local HTTP server used to exercise Live data API pulls."""

    def __init__(self) -> None:
        self.csv_body = CLEAN_CSV.encode("utf-8")
        self.json_body: bytes | None = None
        self.content_type = "text/csv; charset=utf-8"
        self.status = 200
        self.expected_auth: tuple[str, str] | None = None
        self.seen_headers: list[dict[str, str]] = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                owner.seen_headers.append({k.lower(): v for k, v in self.headers.items()})
                if owner.expected_auth is not None:
                    header, value = owner.expected_auth
                    if self.headers.get(header) != value:
                        self.send_response(401)
                        self.end_headers()
                        return
                if owner.status >= 400:
                    self.send_response(owner.status)
                    self.end_headers()
                    self.wfile.write(b"upstream error")
                    return
                body = owner.json_body if owner.json_body is not None else owner.csv_body
                self.send_response(200)
                self.send_header("Content-Type", owner.content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args) -> None:
                return

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def __enter__(self) -> _SourceServer:
        self._thread.start()
        return self

    def __exit__(self, *exc_info) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


# ------------------------------------------------------- source config contract
async def test_api_source_config_validation_and_secret_masking(client):
    session = await register(client)
    token = session["access_token"]

    missing_url = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={"name": f"api-{uuid.uuid4().hex[:6]}", "source_type": "api"},
    )
    assert missing_url.status_code == 422

    bad_scheme = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={
            "name": f"api-{uuid.uuid4().hex[:6]}",
            "source_type": "api",
            "source_config": {"endpoint_url": "ftp://example.com/data.csv"},
        },
    )
    assert bad_scheme.status_code == 422

    token_without_header = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={
            "name": f"api-{uuid.uuid4().hex[:6]}",
            "source_type": "api",
            "source_config": {
                "endpoint_url": "https://example.com/data.csv",
                "auth_token": "secret-token",
            },
        },
    )
    assert token_without_header.status_code == 422

    missing_bucket = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={"name": f"s3-{uuid.uuid4().hex[:6]}", "source_type": "s3"},
    )
    assert missing_bucket.status_code == 422

    created = await register_dataset(
        client,
        token,
        name=f"api-{uuid.uuid4().hex[:6]}",
        source_type="api",
        source_config={
            "endpoint_url": "https://example.com/feed.csv",
            "format": "csv",
            "auth_header": "X-API-Key",
            "auth_token": "super-secret-value",
        },
    )
    assert created["source_type"] == "api"
    config = created["source_config"]
    assert config["endpoint_url"] == "https://example.com/feed.csv"
    assert config["auth_header"] == "X-API-Key"
    assert config["auth_configured"] is True
    assert "auth_token" not in config
    assert "super-secret-value" not in str(created)
    assert "trigger_token" not in created

    detail = (
        await client.get(f"/api/v1/datasets/{created['id']}", headers=auth(token))
    ).json()
    assert detail["source_config"]["auth_configured"] is True
    assert "auth_token" not in detail["source_config"]
    assert "super-secret-value" not in str(detail)
    assert detail["trigger_token"] is None

    listed = (await client.get("/api/v1/datasets", headers=auth(token))).json()
    assert "super-secret-value" not in str(listed)
    assert all("trigger_token" not in item for item in listed)


# ------------------------------------------------------------------- S3 trigger
async def test_s3_trigger_dataset_token_auth_and_ingest(client):
    session = await register(client)
    token = session["access_token"]

    created = await register_dataset(
        client,
        token,
        name=f"s3-{uuid.uuid4().hex[:6]}",
        source_type="s3",
        source_config={"bucket": "acme-raw", "prefix": "orders/", "region": "ap-south-1"},
    )
    assert created["source_type"] == "s3"
    assert created["source_config"] == {
        "endpoint_url": None,
        "format": None,
        "auth_header": None,
        "auth_configured": False,
        "bucket": "acme-raw",
        "prefix": "orders/",
        "region": "ap-south-1",
        "keep_latest_only": False,
        "retention_minutes": 0,
        "auto_pull_enabled": False,
        "auto_pull_minutes": 0,
        "stream_enabled": False,
        "stream_interval_seconds": 0,
        "stream_window_minutes": 0,
    }
    assert "trigger_token" not in created

    detail = (
        await client.get(f"/api/v1/datasets/{created['id']}", headers=auth(token))
    ).json()
    trigger_token = detail["trigger_token"]
    assert trigger_token and len(trigger_token) >= 24

    # Wrong/missing token or wrong method -> rejected.
    missing = await client.post(
        f"/api/v1/triggers/s3/{created['id']}", files=csv_file(CLEAN_CSV)
    )
    assert missing.status_code == 401
    wrong = await client.post(
        f"/api/v1/triggers/s3/{created['id']}",
        headers={"X-Trigger-Token": "not-the-token"},
        files=csv_file(CLEAN_CSV),
    )
    assert wrong.status_code == 401
    assert (
        await client.post("/api/v1/triggers/s3/unknown-id", files=csv_file(CLEAN_CSV))
    ).status_code == 404

    # A non-S3 dataset cannot be triggered through the S3 endpoint.
    upload_ds = await register_dataset(client, token)
    non_s3 = await client.post(
        f"/api/v1/triggers/s3/{upload_ds['id']}",
        headers={"X-Trigger-Token": trigger_token},
        files=csv_file(CLEAN_CSV),
    )
    assert non_s3.status_code == 403

    # Valid trigger ingests without a user JWT and records source_type=s3.
    ok = await client.post(
        f"/api/v1/triggers/s3/{created['id']}",
        headers={"X-Trigger-Token": trigger_token, "X-Idempotency-Key": "s3-event-1"},
        files=csv_file(CLEAN_CSV),
    )
    assert ok.status_code == 201, ok.text
    body = ok.json()
    assert body["source_type"] == "s3"
    assert body["status"] == "PASSED"
    assert body["idempotent_replay"] is False
    assert [c["key"] for c in body["checks"]] == ["strict", "balanced", "baseline"]

    replay = await client.post(
        f"/api/v1/triggers/s3/{created['id']}",
        headers={"X-Trigger-Token": trigger_token, "X-Idempotency-Key": "s3-event-1"},
        files=csv_file(CLEAN_CSV),
    )
    assert replay.status_code == 200
    assert replay.json()["id"] == body["id"]
    assert replay.json()["idempotent_replay"] is True

    # The owner sees the triggered run in global and per-dataset history.
    runs = (await client.get("/api/v1/runs", headers=auth(token))).json()
    assert runs["total"] == 1
    assert runs["items"][0]["source_type"] == "s3"
    assert runs["items"][0]["dataset_id"] == created["id"]
    assert [c["key"] for c in runs["items"][0]["checks"]] == [
        "strict",
        "balanced",
        "baseline",
    ]
    detail_after = (
        await client.get(f"/api/v1/datasets/{created['id']}", headers=auth(token))
    ).json()
    assert detail_after["run_count"] == 1
    assert detail_after["passed_runs"] == 1
    assert detail_after["latest_run"]["source_type"] == "s3"
    assert detail_after["healthy"] is True
    assert detail_after["trigger_token"] == trigger_token


# -------------------------------------------------------------- Live API pull
async def test_live_api_pull_success_auth_failure_and_errors(client):
    session = await register(client)
    token = session["access_token"]

    with _SourceServer() as source:
        source.expected_auth = ("x-api-key", "pull-secret")
        created = await register_dataset(
            client,
            token,
            name=f"api-{uuid.uuid4().hex[:6]}",
            source_type="api",
            source_config={
                "endpoint_url": f"{source.base_url}/feed.csv",
                "format": "auto",
                "auth_header": "X-API-Key",
                "auth_token": "pull-secret",
            },
        )
        assert created["source_config"]["auth_configured"] is True

        pulled = await client.post(
            f"/api/v1/datasets/{created['id']}/pull", headers=auth(token)
        )
        assert pulled.status_code == 201, pulled.text
        body = pulled.json()
        assert body["source_type"] == "api"
        assert body["status"] == "PASSED"
        assert body["total_rows"] == 3
        assert len(body["checks"]) == 3
        assert source.seen_headers[-1].get("x-api-key") == "pull-secret"

        # The server now serves a dirty payload -> BLOCKED with quarantine.
        source.csv_body = DIRTY_CSV.encode("utf-8")
        dirty = await client.post(
            f"/api/v1/datasets/{created['id']}/pull", headers=auth(token)
        )
        assert dirty.status_code == 201
        dirty_body = dirty.json()
        assert dirty_body["status"] == "BLOCKED"
        assert dirty_body["invalid_rows"] == 3
        assert checks_by_key(dirty_body)["baseline"]["status"] == "PASSED"
        quarantine = (
            await client.get(
                f"/api/v1/quarantine/{created['id']}?run_id={dirty_body['id']}",
                headers=auth(token),
            )
        ).json()
        assert quarantine["total"] == 3
        assert all(row["run_id"] == dirty_body["id"] for row in quarantine["items"])

        # Upstream HTTP error -> 502 with a helpful detail.
        source.status = 500
        upstream_error = await client.post(
            f"/api/v1/datasets/{created['id']}/pull", headers=auth(token)
        )
        assert upstream_error.status_code == 502
        assert "500" in upstream_error.json()["detail"]

        # Wrong credentials -> upstream 401 -> 502.
        source.status = 200
        source.expected_auth = ("x-api-key", "rotated-secret")
        unauthorized = await client.post(
            f"/api/v1/datasets/{created['id']}/pull", headers=auth(token)
        )
        assert unauthorized.status_code == 502
        assert "401" in unauthorized.json()["detail"]

        # Unreachable port -> 502.
        closed = await register_dataset(
            client,
            token,
            name=f"api-dead-{uuid.uuid4().hex[:6]}",
            source_type="api",
            source_config={"endpoint_url": "http://127.0.0.1:9/nothing.csv"},
        )
        unreachable = await client.post(
            f"/api/v1/datasets/{closed['id']}/pull", headers=auth(token)
        )
        assert unreachable.status_code == 502

    # Non-API datasets cannot be pulled.
    upload_ds = await register_dataset(client, token)
    not_api = await client.post(
        f"/api/v1/datasets/{upload_ds['id']}/pull", headers=auth(token)
    )
    assert not_api.status_code == 422

    runs = (
        await client.get(f"/api/v1/runs?dataset_id={created['id']}", headers=auth(token))
    ).json()
    assert runs["total"] == 2
    assert all(item["source_type"] == "api" for item in runs["items"])
    assert {item["status"] for item in runs["items"]} == {"PASSED", "BLOCKED"}


# ------------------------------------------------------- PATCH + DELETE dataset
async def test_patch_dataset_settings_rules_and_source_secrets(client):
    session = await register(client)
    token = session["access_token"]

    created = await register_dataset(
        client,
        token,
        name=f"api-{uuid.uuid4().hex[:6]}",
        source_type="api",
        source_config={
            "endpoint_url": "https://example.com/v1.csv",
            "format": "csv",
            "auth_header": "Authorization",
            "auth_token": "keep-me",
        },
    )
    dataset_id = created["id"]

    # Rename + SLA + rules.
    renamed = f"renamed-{uuid.uuid4().hex[:6]}"
    patched = await client.patch(
        f"/api/v1/datasets/{dataset_id}",
        headers=auth(token),
        json={
            "name": renamed,
            "sla_interval_minutes": 15,
            "rule_config": {"required_columns": ["id"], "unique_columns": ["id"]},
        },
    )
    assert patched.status_code == 200, patched.text
    body = patched.json()
    assert body["name"] == renamed
    assert body["sla_interval_minutes"] == 15
    assert body["rule_config"]["required_columns"] == ["id"]
    assert body["rule_config"]["unique_columns"] == ["id"]
    assert body["source_type"] == "api"
    assert body["source_config"]["auth_configured"] is True

    # Omitting auth_token keeps the stored secret.
    keep = await client.patch(
        f"/api/v1/datasets/{dataset_id}",
        headers=auth(token),
        json={"source_config": {"endpoint_url": "https://example.com/v2.csv"}},
    )
    assert keep.status_code == 200, keep.text
    assert keep.json()["source_config"]["endpoint_url"] == "https://example.com/v2.csv"
    assert keep.json()["source_config"]["auth_configured"] is True
    assert keep.json()["source_config"]["format"] == "csv"

    # Explicit empty auth_token clears the secret.
    cleared = await client.patch(
        f"/api/v1/datasets/{dataset_id}",
        headers=auth(token),
        json={"source_config": {"auth_token": ""}},
    )
    assert cleared.status_code == 200, cleared.text
    assert cleared.json()["source_config"]["auth_configured"] is False
    assert cleared.json()["source_config"]["endpoint_url"] == "https://example.com/v2.csv"

    # Invalid partial source update is rejected (bad URL) without corrupting state.
    bad = await client.patch(
        f"/api/v1/datasets/{dataset_id}",
        headers=auth(token),
        json={"source_config": {"endpoint_url": "not-a-url"}},
    )
    assert bad.status_code == 422

    # Rules now only require id/unique id: the previously dirty email/age data passes.
    ok = await ingest(client, token, dataset_id, csv_file("id,email,age\n1,,999\n2,,abc\n"))
    assert ok.status_code == 201
    assert ok.json()["status"] == "PASSED"

    duplicate = await ingest(client, token, dataset_id, csv_file("id,email\n1,a\n1,b\n"))
    assert duplicate.status_code == 201
    assert duplicate.json()["status"] == "BLOCKED"
    assert duplicate.json()["failure_summary"] == {"UNIQUE(id)": 2}

    # source_type is immutable: unknown field rejected, source_type not accepted.
    immutable = await client.patch(
        f"/api/v1/datasets/{dataset_id}",
        headers=auth(token),
        json={"source_type": "upload"},
    )
    assert immutable.status_code == 422

    # Duplicate rename conflicts.
    other = await register_dataset(client, token)
    conflict = await client.patch(
        f"/api/v1/datasets/{dataset_id}",
        headers=auth(token),
        json={"name": other["name"]},
    )
    assert conflict.status_code == 409

    # Invalid SLA bounds.
    assert (
        await client.patch(
            f"/api/v1/datasets/{dataset_id}",
            headers=auth(token),
            json={"sla_interval_minutes": 0},
        )
    ).status_code == 422


async def test_patch_s3_source_and_delete_cascades(client):
    session = await register(client)
    token = session["access_token"]

    s3 = await register_dataset(
        client,
        token,
        name=f"s3-{uuid.uuid4().hex[:6]}",
        source_type="s3",
        source_config={"bucket": "first-bucket"},
    )
    detail = (
        await client.get(f"/api/v1/datasets/{s3['id']}", headers=auth(token))
    ).json()
    trigger_token = detail["trigger_token"]
    patched = await client.patch(
        f"/api/v1/datasets/{s3['id']}",
        headers=auth(token),
        json={"source_config": {"bucket": "second-bucket", "prefix": "in/"}},
    )
    assert patched.status_code == 200, patched.text
    assert patched.json()["source_config"]["bucket"] == "second-bucket"
    assert patched.json()["source_config"]["prefix"] == "in/"
    # Token is unchanged by a source config edit.
    detail_after = (
        await client.get(f"/api/v1/datasets/{s3['id']}", headers=auth(token))
    ).json()
    assert detail_after["trigger_token"] == trigger_token

    # Create runs, quarantine rows, and alerts, then delete the dataset.
    dirty = await client.post(
        f"/api/v1/triggers/s3/{s3['id']}",
        headers={"X-Trigger-Token": trigger_token},
        files=csv_file(DIRTY_CSV),
    )
    assert dirty.status_code == 201
    assert dirty.json()["status"] == "BLOCKED"
    alerts_before = (await client.get("/api/v1/alerts", headers=auth(token))).json()
    assert len(alerts_before) == 1

    deleted = await client.delete(f"/api/v1/datasets/{s3['id']}", headers=auth(token))
    assert deleted.status_code == 204
    assert (await client.get(f"/api/v1/datasets/{s3['id']}", headers=auth(token))).status_code == 404
    assert (await client.get("/api/v1/datasets", headers=auth(token))).json() == []
    assert (await client.get("/api/v1/runs", headers=auth(token))).json()["total"] == 0
    assert (await client.get("/api/v1/alerts", headers=auth(token))).json() == []
    sla = (await client.get("/api/v1/sla/status", headers=auth(token))).json()
    assert sla["total_datasets"] == 0
    assert sla["total_runs"] == 0
    assert sla["unresolved_alerts"] == 0
    # The trigger token no longer works.
    gone = await client.post(
        f"/api/v1/triggers/s3/{s3['id']}",
        headers={"X-Trigger-Token": trigger_token},
        files=csv_file(CLEAN_CSV),
    )
    assert gone.status_code == 404


async def test_delete_dataset_permanently_purges_all_rows(client):
    """Deleting a dataset removes every DB row it owns, stream points included."""
    from sqlalchemy import func, select

    from app.core.database import AsyncSessionLocal
    from app.models.db import (
        Dataset,
        IngestionRun,
        LiveSnapshot,
        LiveStreamPoint,
        QuarantineRow,
        SlaAlert,
    )

    session = await register(client)
    token = session["access_token"]
    with _SourceServer() as source:
        source.csv_body = DIRTY_CSV.encode("utf-8")
        dataset = await register_dataset(
            client,
            token,
            name=f"purge-{uuid.uuid4().hex[:6]}",
            source_type="api",
            rule_config=VALID_RULES,
            source_config={
                "endpoint_url": f"{source.base_url}/feed.csv",
                "stream_enabled": True,
                "stream_interval_seconds": 1,
            },
        )
        manual = await client.post(
            f"/api/v1/datasets/{dataset['id']}/pull", headers=auth(token)
        )
        assert manual.status_code == 201, manual.text
        outcomes = await run_stream_cycle(dataset_ids=[dataset["id"]])
        assert outcomes and outcomes[0]["status"] == "stored"

        async def counts() -> dict[str, int]:
            async with AsyncSessionLocal() as db:
                out = {}
                for label, model in (
                    ("datasets", Dataset),
                    ("ingestion_runs", IngestionRun),
                    ("live_snapshots", LiveSnapshot),
                    ("live_stream_points", LiveStreamPoint),
                    ("quarantine_rows", QuarantineRow),
                    ("sla_alerts", SlaAlert),
                ):
                    out[label] = int(
                        (
                            await db.execute(
                                select(func.count(model.id)).where(
                                    model.dataset_id == dataset["id"]
                                )
                                if hasattr(model, "dataset_id")
                                else select(func.count(model.id)).where(
                                    model.id == dataset["id"]
                                )
                            )
                        ).scalar_one()
                    )
                return out

        before = await counts()
        assert before["datasets"] == 1
        assert before["ingestion_runs"] >= 2
        assert before["live_snapshots"] >= 1
        assert before["live_stream_points"] >= 1
        assert before["quarantine_rows"] >= 1

        deleted = await client.delete(
            f"/api/v1/datasets/{dataset['id']}", headers=auth(token)
        )
        assert deleted.status_code == 204
        assert await counts() == {
            "datasets": 0,
            "ingestion_runs": 0,
            "live_snapshots": 0,
            "live_stream_points": 0,
            "quarantine_rows": 0,
            "sla_alerts": 0,
        }
        assert (
            await client.get(
                f"/api/v1/datasets/{dataset['id']}", headers=auth(token)
            )
        ).status_code == 404


# ------------------------------------------------------------- run history API
async def test_run_history_filters_pagination_and_ordering(client):
    session = await register(client)
    token = session["access_token"]
    first = await register_dataset(client, token, name=f"hist-a-{uuid.uuid4().hex[:6]}")
    second = await register_dataset(client, token, name=f"hist-b-{uuid.uuid4().hex[:6]}")

    # first: PASSED, WARNED (2% soft), BLOCKED; second: PASSED.
    soft_2pct = "id,email,age\n" + "".join(
        f"{i},{'' if i <= 2 else f'u{i}@example.com'},{20 + (i % 40)}\n"
        for i in range(1, 101)
    )
    r1 = (await ingest(client, token, first["id"], csv_file(CLEAN_CSV))).json()
    r2 = (await ingest(client, token, first["id"], csv_file(soft_2pct))).json()
    r3 = (await ingest(client, token, first["id"], csv_file(DIRTY_CSV))).json()
    r4 = (await ingest(client, token, second["id"], csv_file(CLEAN_CSV))).json()
    assert (r1["status"], r2["status"], r3["status"], r4["status"]) == (
        "PASSED",
        "WARNED",
        "BLOCKED",
        "PASSED",
    )

    everything = (await client.get("/api/v1/runs", headers=auth(token))).json()
    assert everything["total"] == 4
    assert everything["limit"] == 50
    assert everything["offset"] == 0
    assert [item["id"] for item in everything["items"]] == [
        r4["id"],
        r3["id"],
        r2["id"],
        r1["id"],
    ]
    assert everything["items"][0]["dataset_name"] == second["name"]
    assert everything["items"][1]["failure_summary"] == r3["failure_summary"]
    assert [c["key"] for c in everything["items"][1]["checks"]] == [
        "strict",
        "balanced",
        "baseline",
    ]

    # Filter by dataset.
    only_first = (
        await client.get(f"/api/v1/runs?dataset_id={first['id']}", headers=auth(token))
    ).json()
    assert only_first["total"] == 3
    assert {item["dataset_id"] for item in only_first["items"]} == {first["id"]}

    # Filter by status (global and combined with dataset).
    warned = (await client.get("/api/v1/runs?status=WARNED", headers=auth(token))).json()
    assert warned["total"] == 1
    assert warned["items"][0]["id"] == r2["id"]
    assert checks_by_key(warned["items"][0])["strict"]["status"] == "BLOCKED"
    assert checks_by_key(warned["items"][0])["balanced"]["status"] == "WARNED"
    combined = (
        await client.get(
            f"/api/v1/runs?dataset_id={first['id']}&status=BLOCKED",
            headers=auth(token),
        )
    ).json()
    assert [item["id"] for item in combined["items"]] == [r3["id"]]

    # Pagination.
    page_one = (await client.get("/api/v1/runs?limit=2&offset=0", headers=auth(token))).json()
    page_two = (await client.get("/api/v1/runs?limit=2&offset=2", headers=auth(token))).json()
    assert page_one["total"] == 4
    assert page_two["total"] == 4
    assert [item["id"] for item in page_one["items"]] == [r4["id"], r3["id"]]
    assert [item["id"] for item in page_two["items"]] == [r2["id"], r1["id"]]
    assert page_one["limit"] == 2 and page_two["offset"] == 2

    # Validation errors.
    assert (await client.get("/api/v1/runs?status=NOPE", headers=auth(token))).status_code == 422
    assert (await client.get("/api/v1/runs?limit=0", headers=auth(token))).status_code == 422
    assert (await client.get("/api/v1/runs?limit=500", headers=auth(token))).status_code == 422
    assert (await client.get("/api/v1/runs?offset=-1", headers=auth(token))).status_code == 422


# ------------------------------------------- per-dataset detail + scoped views
async def test_dataset_detail_counts_filters_and_scoped_copilot(client):
    session = await register(client)
    token = session["access_token"]
    alpha = await register_dataset(client, token, name=f"alpha-{uuid.uuid4().hex[:6]}")
    beta = await register_dataset(client, token, name=f"beta-{uuid.uuid4().hex[:6]}")

    # Empty detail.
    fresh = (
        await client.get(f"/api/v1/datasets/{alpha['id']}", headers=auth(token))
    ).json()
    assert fresh["run_count"] == 0
    assert fresh["latest_run"] is None
    assert fresh["latest_run_status"] is None
    assert fresh["latest_checks"] == []
    assert fresh["quarantine_count"] == 0
    assert fresh["open_alert_count"] == 0
    assert fresh["healthy"] is True
    assert fresh["breached"] is False

    clean = (await ingest(client, token, alpha["id"], csv_file(CLEAN_CSV))).json()
    dirty = (await ingest(client, token, alpha["id"], csv_file(DIRTY_CSV))).json()
    await ingest(client, token, beta["id"], csv_file(DIRTY_CSV))

    detail = (
        await client.get(f"/api/v1/datasets/{alpha['id']}", headers=auth(token))
    ).json()
    assert detail["run_count"] == 2
    assert detail["passed_runs"] == 1
    assert detail["warned_runs"] == 0
    assert detail["blocked_runs"] == 1
    assert detail["quarantine_count"] == 3
    assert detail["open_alert_count"] == 1
    assert detail["latest_run"]["id"] == dirty["id"]
    assert detail["latest_run"]["failure_summary"] == dirty["failure_summary"]
    assert [c["key"] for c in detail["latest_run"]["checks"]] == [
        "strict",
        "balanced",
        "baseline",
    ]
    assert detail["latest_run_status"] == "BLOCKED"
    assert detail["breached"] is True
    assert detail["healthy"] is False

    # Quarantine filter by run_id returns only that run's rows.
    rows_for_clean = (
        await client.get(
            f"/api/v1/quarantine/{alpha['id']}?run_id={clean['id']}", headers=auth(token)
        )
    ).json()
    assert rows_for_clean["total"] == 0
    rows_for_dirty = (
        await client.get(
            f"/api/v1/quarantine/{alpha['id']}?run_id={dirty['id']}", headers=auth(token)
        )
    ).json()
    assert rows_for_dirty["total"] == 3

    # Alerts filter by dataset_id.
    all_alerts = (await client.get("/api/v1/alerts", headers=auth(token))).json()
    assert len(all_alerts) == 2
    alpha_alerts = (
        await client.get(f"/api/v1/alerts?dataset_id={alpha['id']}", headers=auth(token))
    ).json()
    assert len(alpha_alerts) == 1
    assert alpha_alerts[0]["dataset_id"] == alpha["id"]
    assert alpha_alerts[0]["message"] == next(
        a["message"] for a in all_alerts if a["dataset_id"] == alpha["id"]
    )
    beta_alerts = (
        await client.get(f"/api/v1/alerts?dataset_id={beta['id']}", headers=auth(token))
    ).json()
    assert len(beta_alerts) == 1
    assert beta_alerts[0]["dataset_id"] == beta["id"]

    # Scoped Copilot is AI-only: without a key it answers unavailable and
    # leaks no dataset names (alpha's or beta's).
    scoped = await client.post(
        "/api/v1/ai/chat",
        headers=auth(token),
        json={
            "dataset_id": alpha["id"],
            "message": "Why did this dataset fail? Show failed runs and quarantine samples.",
        },
    )
    assert scoped.status_code == 200, scoped.text
    scoped_body = scoped.json()
    assert scoped_body["source"] == "unavailable"
    assert scoped_body["tools_used"] == []
    assert "AI Copilot is not configured" in scoped_body["answer"]
    assert beta["name"] not in scoped_body["answer"]

    # Unscoped Copilot is equally unavailable without a key.
    unscoped = await client.post(
        "/api/v1/ai/chat",
        headers=auth(token),
        json={"message": "Summarize my SLA status."},
    )
    assert unscoped.status_code == 200
    assert unscoped.json()["source"] == "unavailable"
    assert alpha["name"] not in unscoped.json()["answer"]
    assert beta["name"] not in unscoped.json()["answer"]

    # Scoping to another user's dataset is rejected with 404; unknown ID too.
    other = await register(client)
    other_token = other["access_token"]
    stolen = await client.post(
        "/api/v1/ai/chat",
        headers=auth(other_token),
        json={"dataset_id": alpha["id"], "message": "Summarize my SLA status."},
    )
    assert stolen.status_code == 404
    unknown = await client.post(
        "/api/v1/ai/chat",
        headers=auth(token),
        json={"dataset_id": "does-not-exist", "message": "Summarize my SLA status."},
    )
    assert unknown.status_code == 404

    # Bob cannot filter his alerts/quarantine by Alice's dataset id either.
    assert (
        await client.get(f"/api/v1/alerts?dataset_id={alpha['id']}", headers=auth(other_token))
    ).status_code == 404
    assert (
        await client.get(
            f"/api/v1/quarantine/{alpha['id']}?run_id={dirty['id']}",
            headers=auth(other_token),
        )
    ).status_code == 404

    # Resolving alpha's alert drops only alpha's open alert count.
    resolved = await client.patch(
        f"/api/v1/alerts/{alpha_alerts[0]['id']}/resolve", headers=auth(token)
    )
    assert resolved.status_code == 200
    alpha_after = (
        await client.get(f"/api/v1/datasets/{alpha['id']}", headers=auth(token))
    ).json()
    beta_after = (
        await client.get(f"/api/v1/datasets/{beta['id']}", headers=auth(token))
    ).json()
    assert alpha_after["open_alert_count"] == 0
    assert beta_after["open_alert_count"] == 1


@pytest.mark.parametrize("bad_name", ["", "   "])
async def test_dataset_name_validation_rejects_blank(client, bad_name):
    session = await register(client)
    token = session["access_token"]
    response = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={"name": bad_name},
    )
    assert response.status_code == 422


# ------------------------------------------------- JSON -> CSV live API pulls
def test_json_records_to_csv_shapes(tmp_path):
    cases = [
        (
            {"symbol": "BTCUSDT", "price": "45648.67"},
            [["symbol", "price"], ["BTCUSDT", "45648.67"]],
        ),
        (
            [
                {"id": 1, "user": {"name": "Ada"}, "tags": ["x"]},
                {"id": 2, "user": {"name": "Grace"}, "extra": True},
            ],
            [
                ["id", "user.name", "tags", "extra"],
                ["1", "Ada", '["x"]', ""],
                ["2", "Grace", "", "true"],
            ],
        ),
        (
            {"status": "ok", "data": [{"id": 1}, {"id": 2}]},
            [["id", "status"], ["1", "ok"], ["2", "ok"]],
        ),
        (
            [["id", "email"], ["1", "ada@example.com"]],
            [["id", "email"], ["1", "ada@example.com"]],
        ),
        ([1, 2, 3], [["value"], ["1"], ["2"], ["3"]]),
        ([[1, "a"], [2, "b"]], [["column_1", "column_2"], ["1", "a"], ["2", "b"]]),
    ]
    for index, (payload, expected) in enumerate(cases):
        raw = tmp_path / f"in{index}.json"
        out = tmp_path / f"out{index}.csv"
        raw.write_text(json.dumps(payload), encoding="utf-8")
        size = json_records_to_csv(raw, out)
        assert size == out.stat().st_size
        with out.open(newline="", encoding="utf-8") as handle:
            assert list(csv.reader(handle)) == expected


def test_json_conversion_is_lossless_for_siblings_collisions_and_data_rows(tmp_path):
    cases = [
        # Wrapper siblings are broadcast, not discarded.
        (
            {"latitude": 17.385, "count": 2, "data": [{"id": 1}, {"id": 2}]},
            [["id", "latitude", "count"], ["1", "17.385", "2"], ["2", "17.385", "2"]],
        ),
        # A record field holding a list of objects expands; scalar fields stay.
        (
            {"id": 1, "hobbies": [{"n": "a"}, {"n": "b"}]},
            [["n", "id"], ["a", "1"], ["b", "1"]],
        ),
        # Flattened header collisions keep both values.
        ({"a.b": 1, "a": {"b": 2}}, [["a.b", "a.b_2"], ["1", "2"]]),
        # Numeric/date first rows are data, not headers.
        (
            [["2024-01-01", "20.5"], ["2024-01-02", "19.7"]],
            [["column_1", "column_2"], ["2024-01-01", "20.5"], ["2024-01-02", "19.7"]],
        ),
        # A scalar-list field on a single record stays one row (JSON cell).
        (
            {"name": "x", "values": [1, 2, 3]},
            [["name", "values"], ["x", "[1,2,3]"]],
        ),
        # Wrapped matrix keeps its sibling fields too.
        (
            {"total": 9, "data": [["id", "temp"], ["1", "20.5"]]},
            [["id", "temp", "total"], ["1", "20.5", "9"]],
        ),
    ]
    for index, (payload, expected) in enumerate(cases):
        raw = tmp_path / f"lossless{index}.json"
        out = tmp_path / f"lossless{index}.csv"
        raw.write_text(json.dumps(payload), encoding="utf-8")
        json_records_to_csv(raw, out)
        with out.open(newline="", encoding="utf-8") as handle:
            assert list(csv.reader(handle)) == expected, f"case {index}: {payload!r}"


def test_json_records_to_csv_expands_columnar_blocks(tmp_path):
    # Root-level parallel arrays become one row per index.
    root = tmp_path / "root.json"
    root_out = tmp_path / "root.csv"
    root.write_text(
        json.dumps({"time": ["t1", "t2"], "value": [1.5, 2.5]}),
        encoding="utf-8",
    )
    json_records_to_csv(root, root_out)
    with root_out.open(newline="", encoding="utf-8") as handle:
        assert list(csv.reader(handle)) == [
            ["time", "value"],
            ["t1", "1.5"],
            ["t2", "2.5"],
        ]

    # Open-Meteo-style payload: hourly arrays expand to rows; current and
    # metadata scalars are broadcast across every row.
    raw = tmp_path / "open-meteo.json"
    out = tmp_path / "open-meteo.csv"
    raw.write_text(
        json.dumps(
            {
                "latitude": 17.385,
                "timezone": "GMT",
                "current_units": {"time": "iso8601", "temperature_2m": "°C"},
                "current": {
                    "time": "2026-12-17T17:15",
                    "interval": 900,
                    "temperature_2m": 24.3,
                    "relative_humidity_2m": 65,
                },
                "hourly_units": {"time": "iso8601", "temperature_2m": "°C"},
                "hourly": {
                    "time": ["2026-12-17T00:00", "2026-12-17T01:00"],
                    "temperature_2m": [20.1, 19.7],
                },
            }
        ),
        encoding="utf-8",
    )
    json_records_to_csv(raw, out)
    with out.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
    assert rows[0] == [
        "hourly.time",
        "hourly.temperature_2m",
        "current.time",
        "current.interval",
        "current.temperature_2m",
        "current.relative_humidity_2m",
        "latitude",
        "timezone",
        "current_units.time",
        "current_units.temperature_2m",
        "hourly_units.time",
        "hourly_units.temperature_2m",
    ]
    assert rows[1] == [
        "2026-12-17T00:00",
        "20.1",
        "2026-12-17T17:15",
        "900",
        "24.3",
        "65",
        "17.385",
        "GMT",
        "iso8601",
        "°C",
        "iso8601",
        "°C",
    ]
    assert rows[2][0:2] == ["2026-12-17T01:00", "19.7"]
    assert rows[2][6:8] == ["17.385", "GMT"]

    # Multiple columnar blocks align by index; shorter blocks are padded.
    multi = tmp_path / "multi.json"
    multi_out = tmp_path / "multi.csv"
    multi.write_text(
        json.dumps(
            {
                "hourly": {"time": ["h1", "h2"]},
                "daily": {"time": ["d1"]},
            }
        ),
        encoding="utf-8",
    )
    json_records_to_csv(multi, multi_out)
    with multi_out.open(newline="", encoding="utf-8") as handle:
        assert list(csv.reader(handle)) == [
            ["hourly.time", "daily.time"],
            ["h1", "d1"],
            ["h2", ""],
        ]


async def test_live_api_pull_converts_json_to_csv(client):
    session = await register(client)
    token = session["access_token"]

    with _SourceServer() as source:
        source.content_type = "application/json"
        source.json_body = json.dumps(
            {"symbol": "BTCUSDT", "price": "45648.67000000"}
        ).encode()
        single = await register_dataset(
            client,
            token,
            name=f"json-single-{uuid.uuid4().hex[:6]}",
            source_type="api",
            source_config={"endpoint_url": f"{source.base_url}/ticker", "format": "auto"},
            rule_config={
                "required_columns": ["symbol", "price"],
                "non_null_columns": ["symbol"],
            },
        )
        pulled = await client.post(
            f"/api/v1/datasets/{single['id']}/pull", headers=auth(token)
        )
        assert pulled.status_code == 201, pulled.text
        body = pulled.json()
        assert body["status"] == "PASSED"
        assert body["total_rows"] == 1
        live = (
            await client.get(f"/api/v1/datasets/{single['id']}/live", headers=auth(token))
        ).json()
        assert live["latest"]["columns"] == ["symbol", "price"]
        assert live["latest"]["rows"] == [
            {"symbol": "BTCUSDT", "price": "45648.67000000"}
        ]

        # text/plain JSON at a suffix-less URL is sniffed, unwrapped, and flattened.
        source.content_type = "text/plain"
        source.json_body = json.dumps(
            {
                "status": "ok",
                "data": [
                    {
                        "id": 1,
                        "user": {"name": "Ada", "email": "ada@example.com"},
                        "age": 31,
                        "tags": ["x", "y"],
                    },
                    {
                        "id": 2,
                        "user": {"name": "Grace", "email": "grace@example.com"},
                        "age": 36,
                        "tags": [],
                    },
                ],
            }
        ).encode()
        nested = await register_dataset(
            client,
            token,
            name=f"json-nested-{uuid.uuid4().hex[:6]}",
            source_type="api",
            source_config={"endpoint_url": f"{source.base_url}/feed", "format": "auto"},
            rule_config={
                "required_columns": ["id", "user.name", "user.email", "age"],
                "unique_columns": ["id"],
                "non_null_columns": ["user.email"],
                "regex_rules": {"user.email": r"^[^@\s]+@[^@\s]+\.[^@\s]+$"},
                "numeric_ranges": {"age": {"min": 0, "max": 120}},
            },
        )
        pulled = await client.post(
            f"/api/v1/datasets/{nested['id']}/pull", headers=auth(token)
        )
        assert pulled.status_code == 201, pulled.text
        assert pulled.json()["status"] == "PASSED"
        assert pulled.json()["total_rows"] == 2
        live = (
            await client.get(f"/api/v1/datasets/{nested['id']}/live", headers=auth(token))
        ).json()
        assert live["latest"]["columns"] == [
            "id",
            "user.name",
            "user.email",
            "age",
            "tags",
            "status",
        ]
        assert live["latest"]["rows"][0]["user.email"] == "ada@example.com"
        assert live["latest"]["rows"][0]["status"] == "ok"
        assert live["latest"]["rows"][0]["tags"] == '["x","y"]'

        # Array of arrays with a header row, using an explicit json format hint.
        source.content_type = "text/plain"
        source.json_body = json.dumps(
            [["id", "email", "age"], ["1", "ada@example.com", "31"]]
        ).encode()
        matrix = await register_dataset(
            client,
            token,
            name=f"json-matrix-{uuid.uuid4().hex[:6]}",
            source_type="api",
            source_config={"endpoint_url": f"{source.base_url}/rows", "format": "json"},
        )
        pulled = await client.post(
            f"/api/v1/datasets/{matrix['id']}/pull", headers=auth(token)
        )
        assert pulled.status_code == 201, pulled.text
        assert pulled.json()["status"] == "PASSED"
        assert pulled.json()["total_rows"] == 1

        # Columnar JSON (Open-Meteo style) expands parallel arrays into rows.
        source.content_type = "application/json"
        source.json_body = json.dumps(
            {
                "latitude": 17.385,
                "current": {
                    "time": "2026-12-17T17:15",
                    "temperature_2m": 24.3,
                    "relative_humidity_2m": 65,
                },
                "hourly": {
                    "time": ["2026-12-17T00:00", "2026-12-17T01:00"],
                    "temperature_2m": [20.1, 19.7],
                },
            }
        ).encode()
        weather = await register_dataset(
            client,
            token,
            name=f"json-columnar-{uuid.uuid4().hex[:6]}",
            source_type="api",
            source_config={
                "endpoint_url": f"{source.base_url}/forecast",
                "format": "auto",
            },
            rule_config={
                "required_columns": ["hourly.time", "hourly.temperature_2m"],
                "numeric_ranges": {"hourly.temperature_2m": {"min": -50, "max": 60}},
            },
        )
        pulled = await client.post(
            f"/api/v1/datasets/{weather['id']}/pull", headers=auth(token)
        )
        assert pulled.status_code == 201, pulled.text
        assert pulled.json()["status"] == "PASSED"
        assert pulled.json()["total_rows"] == 2
        live = (
            await client.get(f"/api/v1/datasets/{weather['id']}/live", headers=auth(token))
        ).json()
        assert live["latest"]["columns"][:6] == [
            "hourly.time",
            "hourly.temperature_2m",
            "current.time",
            "current.temperature_2m",
            "current.relative_humidity_2m",
            "latitude",
        ]
        assert [row["hourly.temperature_2m"] for row in live["latest"]["rows"]] == [
            "20.1",
            "19.7",
        ]
        assert live["latest"]["rows"][0]["current.temperature_2m"] == "24.3"
        assert live["latest"]["rows"][0]["latitude"] == "17.385"

        # Invalid JSON -> 502 with a clear message.
        source.json_body = b'{"broken": '
        broken = await client.post(
            f"/api/v1/datasets/{single['id']}/pull", headers=auth(token)
        )
        assert broken.status_code == 502
        assert "invalid JSON" in broken.json()["detail"]


async def test_manual_upload_accepts_json_and_converts_to_csv(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(
        client,
        token,
        name=f"json-upload-{uuid.uuid4().hex[:6]}",
        rule_config={
            "required_columns": ["hourly.time", "hourly.temperature_2m"],
            "numeric_ranges": {"hourly.temperature_2m": {"min": -50, "max": 60}},
        },
    )
    payload = json.dumps(
        {
            "latitude": 17.385,
            "current": {"time": "2026-12-17T17:15", "temperature_2m": 24.3},
            "hourly": {
                "time": ["2026-12-17T00:00", "2026-12-17T01:00"],
                "temperature_2m": [20.1, 19.7],
            },
        }
    ).encode()
    uploaded = await ingest(
        client,
        token,
        dataset["id"],
        {"file": ("forecast.json", payload, "application/json")},
    )
    assert uploaded.status_code == 201, uploaded.text
    body = uploaded.json()
    assert body["status"] == "PASSED"
    assert body["total_rows"] == 2
    assert body["valid_rows"] == 2
    live = (
        await client.get(f"/api/v1/datasets/{dataset['id']}/live", headers=auth(token))
    ).json()
    assert live["latest"]["columns"][:4] == [
        "hourly.time",
        "hourly.temperature_2m",
        "current.time",
        "current.temperature_2m",
    ]
    assert [row["hourly.temperature_2m"] for row in live["latest"]["rows"]] == [
        "20.1",
        "19.7",
    ]

    # Invalid JSON upload is rejected with 422 and does not create a run.
    broken = await ingest(
        client,
        token,
        dataset["id"],
        {"file": ("broken.json", b'{"broken": ', "application/json")},
    )
    assert broken.status_code == 422
    assert "invalid JSON" in broken.json()["detail"]
    runs = (
        await client.get(f"/api/v1/runs?dataset_id={dataset['id']}", headers=auth(token))
    ).json()
    assert runs["total"] == 1


# ----------------------------------------------------------- live tracking
async def test_live_tracking_endpoint_and_isolation(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token, name=f"live-{uuid.uuid4().hex[:6]}")

    empty = (
        await client.get(f"/api/v1/datasets/{dataset['id']}/live", headers=auth(token))
    ).json()
    assert empty["dataset_id"] == dataset["id"]
    assert empty["source_type"] == "upload"
    assert empty["latest"] is None
    assert empty["pulls"] == []
    assert empty["keep_latest_only"] is False
    assert empty["retention_minutes"] == 0

    first = (await ingest(client, token, dataset["id"], csv_file(CLEAN_CSV))).json()
    second = (await ingest(client, token, dataset["id"], csv_file(DIRTY_CSV))).json()
    live = (
        await client.get(f"/api/v1/datasets/{dataset['id']}/live", headers=auth(token))
    ).json()
    assert live["latest"]["run_id"] == second["id"]
    assert live["latest"]["status"] == "BLOCKED"
    assert live["latest"]["total_rows"] == 5
    assert live["latest"]["columns"] == ["id", "email", "age"]
    assert len(live["latest"]["rows"]) == 5
    assert live["latest"]["rows"][0] == {
        "id": "1",
        "email": "ada@example.com",
        "age": "31",
    }
    assert [item["id"] for item in live["pulls"]] == [second["id"], first["id"]]

    other = await register(client)
    stolen = await client.get(
        f"/api/v1/datasets/{dataset['id']}/live", headers=auth(other["access_token"])
    )
    assert stolen.status_code == 404


# ---------------------------------------------------------- column profiling
PROFILE_CSV = (
    "id,email,age,active,city\n"
    "1,ada@example.com,31,true,Hyd\n"
    "2,,44,false,Hyd\n"
    "3,null,28,true,Sec\n"
    "4,grace@example.com,36,,Sec\n"
    "5,linus@example.com,40,false,Hyd\n"
)


async def test_column_profile_full_scan_on_upload(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token, name=f"profile-{uuid.uuid4().hex[:6]}")
    uploaded = await ingest(client, token, dataset["id"], csv_file(PROFILE_CSV))
    assert uploaded.status_code == 201, uploaded.text

    live = (
        await client.get(f"/api/v1/datasets/{dataset['id']}/live", headers=auth(token))
    ).json()
    profile = live["latest"]["column_profile"]
    assert [entry["name"] for entry in profile] == live["latest"]["columns"]
    by_name = {entry["name"]: entry for entry in profile}

    email = by_name["email"]
    assert email["inferred_type"] == "string"
    assert email["dominant_type_share_pct"] == 100.0
    assert email["null_count"] == 2
    assert email["null_pct"] == 40.0
    assert email["distinct_count"] == 3
    assert email["sample_values"][0] == "ada@example.com"
    assert {item["value"]: item["count"] for item in email["top_values"]} == {
        "ada@example.com": 1,
        "grace@example.com": 1,
        "linus@example.com": 1,
    }

    age = by_name["age"]
    assert age["inferred_type"] == "integer"
    assert age["dominant_type_share_pct"] == 100.0
    assert age["null_count"] == 0
    assert age["distinct_count"] == 5
    assert age["min_value"] == 28.0
    assert age["max_value"] == 44.0

    active = by_name["active"]
    assert active["inferred_type"] == "boolean"
    assert active["null_count"] == 1
    assert active["distinct_count"] == 2
    assert {item["value"]: item["count"] for item in active["top_values"]} == {
        "true": 2,
        "false": 2,
    }

    city = by_name["city"]
    assert city["distinct_count"] == 2
    assert city["top_values"][0] == {"value": "Hyd", "count": 3}

    identifier = by_name["id"]
    assert identifier["inferred_type"] == "integer"
    assert identifier["min_value"] == 1.0
    assert identifier["max_value"] == 5.0


async def test_column_profile_on_api_pull(client):
    session = await register(client)
    token = session["access_token"]
    with _SourceServer() as source:
        source.content_type = "application/json"
        source.json_body = json.dumps(
            {
                "latitude": 17.385,
                "hourly": {
                    "time": ["2026-12-17T00:00", "2026-12-17T01:00"],
                    "temperature_2m": [20.1, 19.7],
                },
            }
        ).encode()
        dataset = await register_dataset(
            client,
            token,
            name=f"profile-api-{uuid.uuid4().hex[:6]}",
            source_type="api",
            rule_config={},
            source_config={"endpoint_url": f"{source.base_url}/forecast"},
        )
        pulled = await client.post(
            f"/api/v1/datasets/{dataset['id']}/pull", headers=auth(token)
        )
        assert pulled.status_code == 201, pulled.text
        assert pulled.json()["status"] == "PASSED"

    live = (
        await client.get(f"/api/v1/datasets/{dataset['id']}/live", headers=auth(token))
    ).json()
    by_name = {entry["name"]: entry for entry in live["latest"]["column_profile"]}
    temperature = by_name["hourly.temperature_2m"]
    assert temperature["inferred_type"] == "number"
    assert temperature["null_count"] == 0
    assert temperature["distinct_count"] == 2
    assert temperature["min_value"] == 19.7
    assert temperature["max_value"] == 20.1
    assert by_name["hourly.time"]["inferred_type"] == "string"
    assert by_name["latitude"]["min_value"] == 17.385


# ------------------------------------------------------------- auto-pull timer
async def test_auto_pull_config_defaults_and_max_validation(client):
    session = await register(client)
    token = session["access_token"]

    created = await register_dataset(
        client,
        token,
        name=f"autopull-{uuid.uuid4().hex[:6]}",
        source_type="api",
        source_config={"endpoint_url": "https://example.com/feed.csv"},
    )
    assert created["source_config"]["auto_pull_enabled"] is True
    assert created["source_config"]["auto_pull_minutes"] == 15
    assert created["source_config"]["stream_enabled"] is True
    assert created["source_config"]["stream_interval_seconds"] == 1
    assert created["source_config"]["stream_window_minutes"] == 15

    too_long = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={
            "name": f"autopull-bad-{uuid.uuid4().hex[:6]}",
            "source_type": "api",
            "source_config": {
                "endpoint_url": "https://example.com/feed.csv",
                "auto_pull_minutes": 16,
            },
        },
    )
    assert too_long.status_code == 422

    disabled = await register_dataset(
        client,
        token,
        name=f"autopull-off-{uuid.uuid4().hex[:6]}",
        source_type="api",
        source_config={
            "endpoint_url": "https://example.com/feed.csv",
            "auto_pull_enabled": False,
            "auto_pull_minutes": 5,
        },
    )
    assert disabled["source_config"]["auto_pull_enabled"] is False
    assert disabled["source_config"]["auto_pull_minutes"] == 5

    # The dashboard Start/Stop pull toggle is a partial PATCH of
    # stream_enabled only; endpoint and other settings are preserved.
    stopped = await client.patch(
        f"/api/v1/datasets/{created['id']}",
        headers=auth(token),
        json={"source_config": {"stream_enabled": False}},
    )
    assert stopped.status_code == 200, stopped.text
    stopped_config = stopped.json()["source_config"]
    assert stopped_config["stream_enabled"] is False
    assert stopped_config["endpoint_url"] == "https://example.com/feed.csv"
    assert stopped_config["stream_interval_seconds"] == 1
    assert stopped_config["stream_window_minutes"] == 15

    restarted = await client.patch(
        f"/api/v1/datasets/{created['id']}",
        headers=auth(token),
        json={"source_config": {"stream_enabled": True}},
    )
    assert restarted.status_code == 200, restarted.text
    assert restarted.json()["source_config"]["stream_enabled"] is True


async def _backdate_dataset(dataset_id: str, minutes: int) -> None:
    from sqlalchemy import update

    from app.core.database import AsyncSessionLocal
    from app.models.db import Dataset as DatasetModel

    async with AsyncSessionLocal() as db:
        await db.execute(
            update(DatasetModel)
            .where(DatasetModel.id == dataset_id)
            .values(
                last_ingested_at=datetime.now(UTC) - timedelta(minutes=minutes),
                is_sla_breached=True,
            )
        )
        await db.commit()


async def test_live_stream_cycle_backs_off_after_failure(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(
        client,
        token,
        name=f"stream-dead-{uuid.uuid4().hex[:6]}",
        source_type="api",
        rule_config={},
        source_config={
            "endpoint_url": "http://127.0.0.1:9/nope.csv",
            "stream_enabled": True,
            "stream_interval_seconds": 60,
        },
    )
    now = datetime.now(UTC)
    state: dict[str, datetime] = {}
    outcomes = await run_stream_cycle(
        dataset_ids=[dataset["id"]], now=now, attempts_state=state
    )
    assert outcomes[0]["status"] == "failed"
    assert dataset["id"] in state
    # Within the backoff window the scheduler does not retry immediately.
    retry = await run_stream_cycle(
        dataset_ids=[dataset["id"]],
        now=now + timedelta(seconds=5),
        attempts_state=state,
    )
    assert retry == []


async def test_stopped_dataset_is_not_pulled_by_any_cycle(client):
    """Stop pull (stream + minute auto-pull both off) fetches nothing."""
    session = await register(client)
    token = session["access_token"]
    with _SourceServer() as source:
        dataset = await register_dataset(
            client,
            token,
            name=f"sched-stopped-{uuid.uuid4().hex[:6]}",
            source_type="api",
            rule_config={},
            source_config={
                "endpoint_url": f"{source.base_url}/feed.csv",
                "auto_pull_enabled": False,
                "auto_pull_minutes": 1,
                "stream_enabled": False,
            },
        )
        await _backdate_dataset(dataset["id"], minutes=5)
        now = datetime.now(UTC)
        streamed = await run_stream_cycle(dataset_ids=[dataset["id"]], now=now)
        assert streamed == []
        assert source.seen_headers == []
        runs = (
            await client.get(
                f"/api/v1/runs?dataset_id={dataset['id']}&limit=1",
                headers=auth(token),
            )
        ).json()
        assert runs["total"] == 0

        # Old-stop state (stream off, stale minute timer on) is also a
        # full stop: an explicit stream_enabled=false wins over auto_pull.
        legacy_stopped = await register_dataset(
            client,
            token,
            name=f"sched-stopped-legacy-{uuid.uuid4().hex[:6]}",
            source_type="api",
            rule_config={},
            source_config={
                "endpoint_url": f"{source.base_url}/feed.csv",
                "auto_pull_enabled": True,
                "auto_pull_minutes": 1,
                "stream_enabled": False,
            },
        )
        await _backdate_dataset(legacy_stopped["id"], minutes=5)
        assert await run_stream_cycle(dataset_ids=[legacy_stopped["id"]], now=now) == []
        assert source.seen_headers == []


async def test_live_stream_cycle_stores_dedupes_and_prunes_window(client):
    session = await register(client)
    token = session["access_token"]
    with _SourceServer() as source:
        dataset = await register_dataset(
            client,
            token,
            name=f"stream-{uuid.uuid4().hex[:6]}",
            source_type="api",
            source_config={
                "endpoint_url": f"{source.base_url}/feed.csv",
                "stream_enabled": True,
                "stream_interval_seconds": 1,
                "stream_window_minutes": 15,
                # Streaming must ignore keep-latest/time retention: the
                # rolling stream window governs point lifetime instead.
                "keep_latest_only": True,
                "retention_minutes": 1,
            },
        )
        # A manual pull creates a non-stream run; history must roll it out
        # together with the window (asserted via the final run count below).
        manual = await client.post(
            f"/api/v1/datasets/{dataset['id']}/pull", headers=auth(token)
        )
        assert manual.status_code == 201, manual.text
        t0 = datetime.now(UTC)
        state: dict[str, datetime] = {}

        first = await run_stream_cycle(
            dataset_ids=[dataset["id"]], now=t0, attempts_state=state
        )
        assert [(item["status"], item["points"]) for item in first] == [("stored", 3)]

        stream = (
            await client.get(
                f"/api/v1/datasets/{dataset['id']}/live/stream", headers=auth(token)
            )
        ).json()
        assert stream["tag"] == "Last 15 min"
        assert stream["stream_enabled"] is True
        assert stream["interval_seconds"] == 1
        assert stream["window_minutes"] == 15
        assert stream["total_points"] == 3
        assert stream["columns"] == ["id", "email", "age"]
        assert stream["points"][0]["row"]["email"] == "ada@example.com"
        assert stream["latest_quality_status"] == "PASSED"

        # Unchanged payload one second later: fetched but not stored again.
        second = await run_stream_cycle(
            dataset_ids=[dataset["id"]],
            now=t0 + timedelta(seconds=1),
            attempts_state=state,
        )
        assert [(item["status"], item["points"]) for item in second] == [("deduped", 0)]

        # Changed payload: new points are appended inside the window.
        source.csv_body = (CLEAN_CSV + "4,extra@example.com,50\n").encode()
        third = await run_stream_cycle(
            dataset_ids=[dataset["id"]],
            now=t0 + timedelta(seconds=2),
            attempts_state=state,
        )
        assert [(item["status"], item["points"]) for item in third] == [("stored", 4)]
        mid_stream = (
            await client.get(
                f"/api/v1/datasets/{dataset['id']}/live/stream", headers=auth(token)
            )
        ).json()
        assert mid_stream["total_points"] == 7  # both batches kept in window

        # 16 minutes later both earlier batches are outside the window and
        # pruned with their runs; the (unchanged) data is stored fresh so
        # the window again holds the latest copy.
        fourth = await run_stream_cycle(
            dataset_ids=[dataset["id"]],
            now=t0 + timedelta(minutes=16),
            attempts_state=state,
        )
        assert fourth[0]["status"] == "stored"

    stream = (
        await client.get(
            f"/api/v1/datasets/{dataset['id']}/live/stream", headers=auth(token)
        )
    ).json()
    assert stream["total_points"] == 4
    runs = (
        await client.get(f"/api/v1/runs?dataset_id={dataset['id']}", headers=auth(token))
    ).json()
    assert runs["total"] == 1


async def test_live_stream_endpoint_disabled_and_isolated(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(
        client,
        token,
        name=f"stream-off-{uuid.uuid4().hex[:6]}",
        source_type="api",
        rule_config={},
        source_config={
            "endpoint_url": "https://example.com/feed.csv",
            "stream_enabled": False,
            "stream_interval_seconds": 5,
            "stream_window_minutes": 10,
        },
    )
    stream = (
        await client.get(
            f"/api/v1/datasets/{dataset['id']}/live/stream", headers=auth(token)
        )
    ).json()
    assert stream["stream_enabled"] is False
    assert stream["interval_seconds"] == 5
    assert stream["window_minutes"] == 10
    assert stream["tag"] == "Last 10 min"
    assert stream["total_points"] == 0
    assert stream["points"] == []
    assert stream["latest_captured_at"] is None

    other = await register(client)
    stolen = await client.get(
        f"/api/v1/datasets/{dataset['id']}/live/stream",
        headers=auth(other["access_token"]),
    )
    assert stolen.status_code == 404

    bad_interval = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={
            "name": f"stream-bad-{uuid.uuid4().hex[:6]}",
            "source_type": "api",
            "source_config": {
                "endpoint_url": "https://example.com/feed.csv",
                "stream_interval_seconds": 0,
            },
        },
    )
    assert bad_interval.status_code == 422
    bad_window = await client.post(
        "/api/v1/datasets/register",
        headers=auth(token),
        json={
            "name": f"stream-bad2-{uuid.uuid4().hex[:6]}",
            "source_type": "api",
            "source_config": {
                "endpoint_url": "https://example.com/feed.csv",
                "stream_window_minutes": 16,
            },
        },
    )
    assert bad_window.status_code == 422


async def test_run_data_endpoint_stream_snapshot_and_unavailable(client):
    session = await register(client)
    token = session["access_token"]

    # Manual upload run: data served from its snapshot + stored profile.
    upload_ds = await register_dataset(
        client, token, name=f"rundata-up-{uuid.uuid4().hex[:6]}"
    )
    uploaded = await ingest(client, token, upload_ds["id"], csv_file(CLEAN_CSV))
    assert uploaded.status_code == 201, uploaded.text
    upload_run_id = uploaded.json()["id"]
    data = (
        await client.get(f"/api/v1/runs/{upload_run_id}/data", headers=auth(token))
    ).json()
    assert data["source"] == "snapshot"
    assert data["columns"] == ["id", "email", "age"]
    assert data["rows"][0]["email"] == "ada@example.com"
    profile_by_name = {entry["name"]: entry for entry in data["profile"]}
    assert profile_by_name["age"]["inferred_type"] == "integer"
    assert profile_by_name["age"]["dominant_type_share_pct"] == 100.0

    other = await register(client)
    stolen = await client.get(
        f"/api/v1/runs/{upload_run_id}/data", headers=auth(other["access_token"])
    )
    assert stolen.status_code == 404

    # Stream run: data served from its captured points.
    with _SourceServer() as source:
        stream_ds = await register_dataset(
            client,
            token,
            name=f"rundata-stream-{uuid.uuid4().hex[:6]}",
            source_type="api",
            source_config={
                "endpoint_url": f"{source.base_url}/feed.csv",
                "stream_enabled": True,
                "stream_interval_seconds": 1,
                "stream_window_minutes": 15,
            },
        )
        outcomes = await run_stream_cycle(
            dataset_ids=[stream_ds["id"]],
            now=datetime.now(UTC),
            attempts_state={},
        )
        assert outcomes[0]["status"] == "stored"
        stream_run_id = outcomes[0]["run_id"]
        data = (
            await client.get(f"/api/v1/runs/{stream_run_id}/data", headers=auth(token))
        ).json()
        assert data["source"] == "stream"
        assert data["captured_at"] is not None
        assert len(data["rows"]) == 3
        assert data["rows"][0]["email"] == "ada@example.com"

        # After points + snapshot roll out of retention, data is unavailable.
        from sqlalchemy import delete as sa_delete

        from app.core.database import AsyncSessionLocal
        from app.models.db import LiveSnapshot, LiveStreamPoint

        async with AsyncSessionLocal() as db:
            await db.execute(
                sa_delete(LiveStreamPoint).where(
                    LiveStreamPoint.run_id == stream_run_id
                )
            )
            await db.execute(
                sa_delete(LiveSnapshot).where(LiveSnapshot.run_id == stream_run_id)
            )
            await db.commit()
        gone = (
            await client.get(f"/api/v1/runs/{stream_run_id}/data", headers=auth(token))
        ).json()
        assert gone["source"] == "unavailable"
        assert gone["rows"] == []


async def test_replay_all_quarantine_rows_bulk_and_scoped(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(
        client, token, name=f"replayall-{uuid.uuid4().hex[:6]}"
    )
    first = await ingest(client, token, dataset["id"], csv_file(DIRTY_CSV))
    assert first.status_code == 201, first.text
    first_run_id = first.json()["id"]
    page = (
        await client.get(
            f"/api/v1/quarantine/{dataset['id']}", headers=auth(token)
        )
    ).json()
    assert page["total"] > 0
    assert all(not item["replayed"] for item in page["items"])

    other = await register(client)
    stolen = await client.post(
        f"/api/v1/quarantine/{dataset['id']}/replay-all",
        headers=auth(other["access_token"]),
    )
    assert stolen.status_code == 404

    wrong_scope = await client.post(
        f"/api/v1/quarantine/{dataset['id']}/replay-all?run_id={uuid.uuid4()}",
        headers=auth(token),
    )
    assert wrong_scope.status_code == 200, wrong_scope.text
    assert wrong_scope.json()["replayed_count"] == 0

    scoped = await client.post(
        f"/api/v1/quarantine/{dataset['id']}/replay-all?run_id={first_run_id}",
        headers=auth(token),
    )
    assert scoped.status_code == 200, scoped.text
    assert scoped.json()["replayed_count"] == page["total"]
    assert scoped.json()["run_id"] == first_run_id

    after = (
        await client.get(
            f"/api/v1/quarantine/{dataset['id']}", headers=auth(token)
        )
    ).json()
    assert all(item["replayed"] for item in after["items"])

    again = await client.post(
        f"/api/v1/quarantine/{dataset['id']}/replay-all", headers=auth(token)
    )
    assert again.json()["replayed_count"] == 0

    # Unscoped replay-all only flips rows that are still pending.
    second = await ingest(client, token, dataset["id"], csv_file(DIRTY_CSV))
    assert second.status_code == 201, second.text
    pending = await client.post(
        f"/api/v1/quarantine/{dataset['id']}/replay-all", headers=auth(token)
    )
    assert pending.json()["replayed_count"] == page["total"]
    assert pending.json()["run_id"] is None


async def test_byok_crud_masking_isolation_and_test_without_key(client):
    session = await register(client)
    token = session["access_token"]

    status = (await client.get("/api/v1/ai/byok", headers=auth(token))).json()
    assert status["configured"] is False
    assert status["source"] == "none"
    assert [p["id"] for p in status["providers"]] == [
        "openai",
        "gemini",
        "claude",
        "groq",
        "nvidia",
        "deepseek",
    ]

    bad_provider = await client.put(
        "/api/v1/ai/byok",
        headers=auth(token),
        json={"provider": "bogus", "api_key": "sk-x"},
    )
    assert bad_provider.status_code == 422

    missing_key = await client.put(
        "/api/v1/ai/byok",
        headers=auth(token),
        json={"provider": "openai", "model": "gpt-4o-mini"},
    )
    assert missing_key.status_code == 422
    assert "api_key is required" in missing_key.json()["detail"]

    saved = await client.put(
        "/api/v1/ai/byok",
        headers=auth(token),
        json={
            "provider": "openai",
            "model": "gpt-4o-mini",
            "api_key": "sk-test1234",
        },
    )
    assert saved.status_code == 200, saved.text
    body = saved.json()
    assert body["configured"] is True
    assert body["source"] == "byok"
    assert body["provider"] == "openai"
    assert body["key_last4"] == "1234"
    assert "sk-test1234" not in saved.text

    fetched = (await client.get("/api/v1/ai/byok", headers=auth(token))).json()
    assert fetched["configured"] is True
    assert fetched["key_last4"] == "1234"
    assert "sk-test1234" not in json.dumps(fetched)

    # Saving without a key keeps the stored key (provider/model change only).
    switched = await client.put(
        "/api/v1/ai/byok",
        headers=auth(token),
        json={"provider": "deepseek", "model": "deepseek-chat"},
    )
    assert switched.json()["configured"] is True
    assert switched.json()["provider"] == "deepseek"
    assert switched.json()["key_last4"] == "1234"

    # Another workspace cannot see or reuse this user's BYOK settings.
    other = await register(client)
    other_status = (
        await client.get("/api/v1/ai/byok", headers=auth(other["access_token"]))
    ).json()
    assert other_status["configured"] is False

    probe = await client.post("/api/v1/ai/byok/test", headers=auth(token))
    assert probe.status_code == 200, probe.text
    assert probe.json()["ok"] is False  # fake key against the real DeepSeek API
    assert probe.json()["provider"] == "deepseek"

    removed = await client.delete("/api/v1/ai/byok", headers=auth(token))
    assert removed.json()["configured"] is False
    no_key = await client.post("/api/v1/ai/byok/test", headers=auth(token))
    assert no_key.status_code == 400


async def test_byok_chat_uses_stored_key_against_local_provider(client):
    seen: dict = {}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", 0))
            payload = json.loads(self.rfile.read(length) or b"{}")
            seen["path"] = self.path
            seen["auth"] = self.headers.get("Authorization")
            seen["payload"] = payload
            messages = payload.get("messages") or []
            if any(m.get("role") == "tool" for m in messages):
                reply = {"choices": [{"message": {"content": "BYOK local reply: datasets are within SLA."}}]}
            else:
                reply = {
                    "choices": [
                        {
                            "message": {
                                "content": None,
                                "tool_calls": [
                                    {
                                        "id": "call_1",
                                        "type": "function",
                                        "function": {
                                            "name": "get_dataset_sla_stats",
                                            "arguments": "{}",
                                        },
                                    }
                                ],
                            }
                        }
                    ]
                }
            data = json.dumps(reply).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, format: str, *args) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        session = await register(client)
        token = session["access_token"]
        base_url = f"http://127.0.0.1:{server.server_address[1]}/v1"
        saved = await client.put(
            "/api/v1/ai/byok",
            headers=auth(token),
            json={
                "provider": "groq",
                "model": "llama-3.3-70b-versatile",
                "base_url": base_url,
                "api_key": "gsk_test_key_9999",
            },
        )
        assert saved.status_code == 200, saved.text

        probe = await client.post("/api/v1/ai/byok/test", headers=auth(token))
        assert probe.json()["ok"] is True, probe.text

        chat = await client.post(
            "/api/v1/ai/chat",
            headers=auth(token),
            json={"message": "Summarize my SLA status."},
        )
        assert chat.status_code == 200, chat.text
        body = chat.json()
        assert body["source"] == "llm"
        assert "BYOK local reply" in body["answer"]
        assert [t["name"] for t in body["tools_used"]] == ["get_dataset_sla_stats"]
        assert seen["path"] == "/v1/chat/completions"
        assert seen["auth"] == "Bearer gsk_test_key_9999"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_anthropic_request_and_response_translation():
    from app.services.ai_agent import TOOL_DEFINITIONS
    from app.services.llm_providers import (
        LLMConfig,
        build_llm_request,
        parse_llm_response,
    )

    config = LLMConfig(
        provider="claude",
        base_url="https://api.anthropic.com/v1",
        api_key="sk-ant-test",
        model="claude-sonnet-4-5",
        kind="anthropic",
    )
    messages = [
        {"role": "system", "content": "You are helpful."},
        {"role": "user", "content": "status?"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "toolu_1",
                    "type": "function",
                    "function": {"name": "get_dataset_sla_stats", "arguments": "{}"},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "toolu_1", "name": "get_dataset_sla_stats", "content": "{}"},
    ]
    url, headers, payload = build_llm_request(
        config, messages, tools=TOOL_DEFINITIONS, temperature=0.1
    )
    assert url == "https://api.anthropic.com/v1/messages"
    assert headers["x-api-key"] == "sk-ant-test"
    assert payload["system"] == "You are helpful."
    assert payload["tools"][0]["input_schema"]["type"] == "object"
    assert "function" not in payload["tools"][0]
    tool_use_block = payload["messages"][1]["content"][0]
    assert tool_use_block["type"] == "tool_use"
    tool_result_block = payload["messages"][2]["content"][0]
    assert tool_result_block["type"] == "tool_result"
    assert tool_result_block["tool_use_id"] == "toolu_1"

    parsed = parse_llm_response(
        config,
        {
            "content": [
                {"type": "text", "text": "hi "},
                {
                    "type": "tool_use",
                    "id": "toolu_9",
                    "name": "get_dataset_sla_stats",
                    "input": {},
                },
            ]
        },
    )
    assert parsed["content"] == "hi "
    assert parsed["tool_calls"] == [
        {"id": "toolu_9", "name": "get_dataset_sla_stats", "arguments": {}}
    ]


async def test_copilot_without_key_is_unavailable_but_profile_tool_works(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(
        client, token, name=f"copilot-profile-{uuid.uuid4().hex[:6]}"
    )
    uploaded = await ingest(client, token, dataset["id"], csv_file(PROFILE_CSV))
    assert uploaded.status_code == 201, uploaded.text

    # The profile tool itself (used by the LLM path) still returns the
    # accurate schema/null facts for this dataset.
    from app.core.config import get_settings
    from app.core.database import AsyncSessionLocal
    from app.services.ai_agent import execute_tool

    async with AsyncSessionLocal() as db:
        payload, _summary = await execute_tool(
            db,
            session["user"]["id"],
            "get_column_profile",
            {},
            get_settings(),
            dataset_id=dataset["id"],
        )
    assert payload["datasets"][0]["worst_columns"][0]["name"] == "email"
    assert payload["datasets"][0]["worst_columns"][0]["null_count"] == 2

    scoped = await client.post(
        "/api/v1/ai/chat",
        headers=auth(token),
        json={
            "message": "Show schema, types, and null counts per column.",
            "dataset_id": dataset["id"],
        },
    )
    assert scoped.status_code == 200, scoped.text
    body = scoped.json()
    # AI-only chat: no key configured -> unavailable, never the local engine.
    assert body["source"] == "unavailable"
    assert body["tools_used"] == []
    assert "AI Copilot is not configured" in body["answer"]

    global_chat = await client.post(
        "/api/v1/ai/chat",
        headers=auth(token),
        json={"message": "Show schema and null counts for my datasets."},
    )
    assert global_chat.status_code == 200, global_chat.text
    global_body = global_chat.json()
    assert global_body["source"] == "unavailable"
    assert global_body["tools_used"] == []


# --------------------------------------------------------------- retention
async def test_retention_keep_latest_only_replaces_previous_data(client):
    session = await register(client)
    token = session["access_token"]
    dataset = await register_dataset(client, token, name=f"retain-{uuid.uuid4().hex[:6]}")
    await ingest(client, token, dataset["id"], csv_file(DIRTY_CSV))
    clean = (await ingest(client, token, dataset["id"], csv_file(CLEAN_CSV))).json()
    runs = (
        await client.get(f"/api/v1/runs?dataset_id={dataset['id']}", headers=auth(token))
    ).json()
    assert runs["total"] == 2

    patched = await client.patch(
        f"/api/v1/datasets/{dataset['id']}",
        headers=auth(token),
        json={"source_config": {"keep_latest_only": True}},
    )
    assert patched.status_code == 200, patched.text
    assert patched.json()["source_config"]["keep_latest_only"] is True
    assert patched.json()["source_config"]["retention_minutes"] == 0

    runs = (
        await client.get(f"/api/v1/runs?dataset_id={dataset['id']}", headers=auth(token))
    ).json()
    assert runs["total"] == 1
    assert runs["items"][0]["id"] == clean["id"]
    detail = (
        await client.get(f"/api/v1/datasets/{dataset['id']}", headers=auth(token))
    ).json()
    assert detail["run_count"] == 1
    assert detail["quarantine_count"] == 0
    assert detail["open_alert_count"] == 0
    alerts = (
        await client.get(f"/api/v1/alerts?dataset_id={dataset['id']}", headers=auth(token))
    ).json()
    assert alerts == []
    live = (
        await client.get(f"/api/v1/datasets/{dataset['id']}/live", headers=auth(token))
    ).json()
    assert live["keep_latest_only"] is True
    assert len(live["pulls"]) == 1
    assert live["latest"]["run_id"] == clean["id"]

    # The next ingestion replaces the retained run.
    dirty = (await ingest(client, token, dataset["id"], csv_file(DIRTY_CSV))).json()
    runs = (
        await client.get(f"/api/v1/runs?dataset_id={dataset['id']}", headers=auth(token))
    ).json()
    assert runs["total"] == 1
    assert runs["items"][0]["id"] == dirty["id"]
    live = (
        await client.get(f"/api/v1/datasets/{dataset['id']}/live", headers=auth(token))
    ).json()
    assert len(live["pulls"]) == 1
    assert live["latest"]["run_id"] == dirty["id"]
    assert live["latest"]["status"] == "BLOCKED"


async def test_time_based_retention_sweep_deletes_old_data(client):
    session = await register(client)
    token = session["access_token"]
    expiring = await register_dataset(
        client,
        token,
        name=f"ttl-{uuid.uuid4().hex[:6]}",
        source_config={"retention_minutes": 30},
    )
    keeper = await register_dataset(client, token, name=f"keep-{uuid.uuid4().hex[:6]}")
    await ingest(client, token, expiring["id"], csv_file(DIRTY_CSV))
    await ingest(client, token, keeper["id"], csv_file(CLEAN_CSV))
    assert expiring["source_config"]["retention_minutes"] == 30

    # Not due yet -> nothing deleted.
    await apply_retention_for_all(now=datetime.now(UTC) + timedelta(minutes=5))
    assert (
        await client.get(f"/api/v1/runs?dataset_id={expiring['id']}", headers=auth(token))
    ).json()["total"] == 1

    # Past the retention window -> runs, snapshots, quarantine, alerts deleted.
    late = await apply_retention_for_all(now=datetime.now(UTC) + timedelta(minutes=31))
    assert late["runs"] >= 1
    assert (
        await client.get(f"/api/v1/runs?dataset_id={expiring['id']}", headers=auth(token))
    ).json()["total"] == 0
    live = (
        await client.get(f"/api/v1/datasets/{expiring['id']}/live", headers=auth(token))
    ).json()
    assert live["latest"] is None
    assert live["pulls"] == []
    alerts = (
        await client.get(f"/api/v1/alerts?dataset_id={expiring['id']}", headers=auth(token))
    ).json()
    assert alerts == []
    detail = (
        await client.get(f"/api/v1/datasets/{expiring['id']}", headers=auth(token))
    ).json()
    assert detail["quarantine_count"] == 0
    assert detail["run_count"] == 0
    assert detail["latest_run"] is None

    # Datasets with retention_minutes=0 keep their history.
    assert (
        await client.get(f"/api/v1/runs?dataset_id={keeper['id']}", headers=auth(token))
    ).json()["total"] == 1
