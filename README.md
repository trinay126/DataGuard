<div align="center">

# DataGuard

### Data Quality & SLA Monitoring Engine

[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.141-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Polars](https://img.shields.io/badge/Polars-2.1-CD792C?logo=polar&logoColor=white)](https://pola.rs/)
[![Tests](https://img.shields.io/badge/tests-55%20passing-brightgreen)](#testing-and-benchmark)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**Validate every ingestion. Quarantine what fails. Know your SLA — live.**

<img src="docs/screenshots/dashboard-stopped.png" alt="DataGuard dataset dashboard with live tracking frozen after Stop pull" width="920">

<sub>FastAPI · Polars · SQLAlchemy 2 · SQLite / PostgreSQL · Optional Redis · Vanilla JS SPA</sub>

</div>

---

## Overview

DataGuard is a full-stack data reliability service for validating incoming data, quarantining bad rows, and keeping freshness SLAs visible in real time. It accepts **manual uploads**, **Live data API** pulls, and **token-authenticated S3 triggers**, streams every file to disk, and evaluates it with Polars against **Strict**, **Balanced**, and **Baseline** checks in a single pass.

Every run is persisted with per-check verdicts, failure summaries, a sampled snapshot, and a full-scan column profile. Invalid rows are isolated in the quarantine inspector with exact failure reasons. A stateful background heartbeat tracks freshness SLAs and raises deduplicated alerts, while an optional **AI Copilot** explains failures through validated, user-scoped read-only tools.

| Pillar | What it does |
|---|---|
| **Three-tier validation** | Strict, Balanced, and Baseline outcomes on every run; Balanced drives the headline status; invalid rows are quarantined with exact rule labels. |
| **Live ingestion** | Per-second HTTP(S) streaming into a rolling Last-15-min window, one-off pulls, manual uploads (CSV, Parquet, JSON), and S3 event triggers. |
| **Data quality** | Full-scan column profiles, six core dimensions (Accuracy, Completeness, Consistency, Validity, Uniqueness, Timeliness), and a dedicated quality workspace. |
| **SLA monitoring** | Freshness heartbeat with atomic breach detection, `FRESHNESS_BREACH` and `QUALITY_FAIL` alerts, retention sweeps, and optional Slack/Discord webhooks. |
| **AI assistance** | BYOK for OpenAI, Gemini, Claude, Groq, NVIDIA, and DeepSeek; one encrypted key per user; dataset-scoped Copilot chat plus a plain-English rule generator. |
| **Production-minded backend** | JWT auth, isolated persistent demo workspaces, sliding-window rate limits, idempotent replays, strict per-owner scoping, cache telemetry, and child-first purge. |

> **Try it in one command:** `./start.sh` → open <http://localhost:8000> → click **Try a demo workspace**.
> No `.env`, database server, Redis, or LLM key is required for the default local setup.

## Screenshots

| Live tracking, frozen on stop | Copilot with a connected model |
|---|---|
| <img src="docs/screenshots/chart-frozen.png" alt="Live tracking chart frozen with a data fetch stopped overlay" width="100%"> | <img src="docs/screenshots/copilot.png" alt="Dataset-scoped Copilot chat with a connected AI provider" width="100%"> |
| **S3 trigger panel** | **Sidebar dataset menu (Rename / Delete)** |
| <img src="docs/screenshots/s3-trigger.png" alt="S3 trigger configuration with token and curl snippet" width="100%"> | <img src="docs/screenshots/sidebar-menu.png" alt="Sidebar dataset three-dot menu with Rename and Delete actions" width="100%"> |

---

## Contents

- **Concepts:** [Architecture](#architecture) · [Validation Engine](#validation-engine) · [Data Sources](#data-sources) · [Live Streaming and Retention](#live-streaming-and-retention) · [Data Quality Profiles](#data-quality-profiles) · [SLA Heartbeat and Alerts](#sla-heartbeat-and-alerts)
- **Using DataGuard:** [Quick Start](#quick-start) · [Dashboard Guide](#dashboard-guide) · [AI Copilot and BYOK](#ai-copilot-and-byok)
- **Reference:** [Security and Isolation](#security-and-isolation) · [API Reference](#api-reference) · [Walkthrough with curl](#walkthrough-with-curl) · [Configuration](#configuration) · [Project Structure](#project-structure) · [Testing and Benchmark](#testing-and-benchmark) · [Design Notes](#design-notes)

---

## Architecture

```mermaid
flowchart LR
    subgraph SOURCES["Ingestion sources"]
        U["Manual upload<br/>CSV · Parquet · JSON"]
        A["Live data API<br/>HTTP(S) · per-second streaming"]
        S["S3 trigger<br/>token-authenticated"]
    end

    subgraph APP["FastAPI application"]
        AUTH["Auth · rate limit<br/>ownership · idempotency"]
        ING["Ingest<br/>stream to temp file"]
        VAL["Polars validation<br/>Strict · Balanced · Baseline"]
        PERSIST["Persist run · snapshot<br/>quarantine · alerts"]
        SCHED["Live scheduler<br/>rolling window"]
        SLA["SLA heartbeat<br/>freshness · retention"]
        COPILOT["Dataset-scoped Copilot<br/>read-only tools"]
    end

    subgraph SHARED["Shared state"]
        DB[("SQLite / PostgreSQL")]
        CACHE[("Memory / Redis")]
    end

    LLM["BYOK or env LLM<br/>6 providers"]
    UI["Single-page dashboard<br/>1s live refresh"]

    U --> AUTH
    S --> AUTH
    A --> SCHED
    SCHED --> AUTH
    UI -->|REST / JSON| AUTH
    AUTH --> ING --> VAL --> PERSIST
    PERSIST --> DB
    PERSIST --> CACHE
    SCHED --> VAL
    SLA --> DB
    SLA --> CACHE
    COPILOT --> DB
    COPILOT -.->|provider API| LLM
```

- **One validation pass, three verdicts:** Strict, Balanced, and Baseline results are computed together and stored on the run; Balanced decides the overall status.
- **Streaming is bounded end to end:** uploads are copied to a temporary file in fixed-size chunks, parsed lazily with Polars' streaming engine, and purged after the run.
- **One shared state layer:** durable data lives in SQLite or PostgreSQL; the cache/rate-limiter/idempotency layer uses memory locally or Redis when `REDIS_URL` is set.
- **In-process background work:** the SLA heartbeat and live-stream scheduler run in the application lifespan. Run one app worker (or one designated scheduler process) until these loops are split out.
- **Consistent request pipeline:**

```text
Authenticate → rate limit → ownership / 404 → idempotency replay → stream to temp file → validate → persist
```

  S3 triggers resolve the dataset and verify type + token before the rate limit. Replayed retries still consume the ingest rate-limit budget.

---

## Quick Start

**Prerequisites:** Python 3.11+ (tested on Python 3.11 in Docker and 3.14 locally). Everything else has a working local-first default.

### Run locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./start.sh
```

Open <http://localhost:8000>. By default DataGuard uses SQLite (`./dataguard.db`), an in-memory cache/rate limiter, and no LLM key. Copy `.env.example` to `.env` to customise settings.

### Other launch options

| Option | Command |
|---|---|
| Development auto-reload | `./start.sh --reload` |
| Custom port | `PORT=8001 ./start.sh` |
| Module entrypoint | `python app/main.py` |
| Docker with persistent SQLite volume | `docker build -t dataguard . && docker run -p 8000:8000 -v dataguard-data:/data dataguard` |
| Full stack: API + PostgreSQL 16 + Redis 7 | `docker compose up --build` |

### Endpoints after launch

| Surface | URL |
|---|---|
| Dashboard SPA | <http://localhost:8000> |
| Swagger UI | <http://localhost:8000/docs> |
| ReDoc | <http://localhost:8000/redoc> |
| Health check | <http://localhost:8000/health> |

`GET /health` reports database/cache status, environment, version, and cache counters (`cache_hits`, `cache_misses`, `cache_hit_rate_pct`, `cache_avg_hit_latency_ms`, `cache_last_hit_latency_ms`).

### Your first two minutes

1. Create an account or click **Try a demo workspace**.
2. Open **Add dataset** and choose a source: Manual upload, Live data API, or S3 trigger.
3. Name the dataset, set its SLA interval, and optionally describe rules in plain English or build them manually.
4. Send data — upload a file, pull from the API, or POST to the trigger endpoint.
5. Inspect the run, quarantined rows, Data Quality profile, and (if configured) ask the Copilot.

---

## Validation Engine

Each dataset stores an optional rule contract (`RuleConfig`). **Rules are optional**: an empty contract accepts any non-empty CSV, Parquet, or JSON file.

### Rule contract

| Rule | JSON key | Severity | Failure label |
|---|---|---|---|
| Required columns (schema) | `required_columns` | **Hard** | `SCHEMA(missing: col)` |
| Non-null values — empty/whitespace/`null`/`none` count as null | `non_null_columns` | Soft | `NOT_NULL(col)` |
| Unique values (nulls ignored) | `unique_columns` | **Hard** | `UNIQUE(col)` |
| Regex on non-empty values — RE2-compatible, no lookarounds/backreferences | `regex_rules` | **Hard** | `REGEX(col)` |
| Inclusive numeric range — non-numeric non-empty values fail | `numeric_ranges` | Soft | `RANGE(col)` |
| At least one data row | always checked | **Hard** | `ROW_COUNT(0)` |

Columns referenced by any rule are automatically added to `required_columns`.

### Three checks, one pass

| Check | Policy | Outcome |
|---|---|---|
| **Strict** | Every row must pass; missing columns, empty files, or any failing row blocks. | `PASSED` / `BLOCKED` |
| **Balanced** | Hard failures (schema, unique, regex) block. Soft failures (nulls, ranges) up to **2% of rows** warn; above 2% block. Empty files block. | `PASSED` / `WARNED` / `BLOCKED` |
| **Baseline** | Required columns exist and the file has at least one row. | `PASSED` / `BLOCKED` |

The **overall run status follows Balanced**. Strict and Baseline outcomes are reported beside it in run records, dashboard cards, run details, history, and Copilot answers.

### Outcome semantics

- **Clean file** → overall `PASSED`, no alert.
- **Soft failures only, ≤ 2% of rows** → overall `WARNED`; invalid rows quarantined; a non-blocking `QUALITY_FAIL` alert is created.
- **Hard failure, > 2% soft failures, missing columns, or 0-row/header-only file** → overall `BLOCKED`; invalid rows quarantined; a blocking `QUALITY_FAIL` alert is created.
- The 2% check uses exact integer math: `soft * 100 > total * 2` blocks; exactly 2% warns.
- Quarantine stores row number, raw values, and `; `-joined failure labels, capped by `MAX_QUARANTINE_ROWS`; `quarantine_truncated` flags overflow.
- Quarantined rows are captured whenever the overall status is `WARNED` or `BLOCKED`.

### Formats and limits

- Accepts `.csv`, `.parquet`, and `.json`; JSON is converted to CSV before validation so every rule behaves identically.
- Uploads and API responses are streamed to a temporary file in bounded chunks and deleted after the run — never read fully into memory.
- Files over `MAX_UPLOAD_MB` (default 100 MB) return `413`; zero-byte and unreadable/invalid uploads return `422`; invalid JSON on an API pull returns `502`.
- Parquet values are cast to strings so schema, null, unique, regex, and range checks behave the same across formats.

---

## Data Sources

`source_type` is fixed after dataset creation; source settings, rules, name, and SLA interval remain editable.

| Source type | How data arrives | Authentication | Best for |
|---|---|---|---|
| `upload` | `POST /api/v1/ingest/{dataset_id}` or drag-and-drop in the dashboard | JWT | Ad-hoc or batch files |
| `api` | `POST /api/v1/datasets/{dataset_id}/pull`, or continuous background streaming | JWT | HTTP(S) feeds and live endpoints |
| `s3` | `POST /api/v1/triggers/s3/{dataset_id}` from your S3 event pipeline | `X-Trigger-Token` | Object-created events via Lambda/Function |

### 1. Manual upload (`upload`)

- Each dataset has a **Send data** panel and a dataset-wide dropzone (drag-and-drop works on every dataset type, including API and S3 datasets, where uploads record manual-upload runs).
- Upload failures appear inline; the dashboard refresh pauses while a file picker is open or a form field is focused.
- The Add-dataset wizard can accept a file up front and upload it automatically right after creation. CSV/JSON files show a first-10-rows preview before you continue; Parquet previews after upload.
- Manual-upload datasets show no streaming/live tags, and their Overview previews the first 10 rows of the latest upload.
- JSON uploads use the same converter as Live data API pulls.

### 2. Live data API (`api`)

Configure `source_config`:

| Field | Default | Notes |
|---|---|---|
| `endpoint_url` | required | `http://` or `https://`; fetched server-side with httpx (30s timeout, redirects followed) |
| `format` | `auto` | `auto`, `csv`, `parquet`, or `json`; `auto` detects from headers, URL suffix, and body sniffing |
| `auth_header` / `auth_token` | empty | Optional upstream header; token is stored server-side and never returned |
| `stream_enabled` | `true` | Continuous per-second streaming; `false` is a master stop |
| `stream_interval_seconds` | `1` | 1–60 seconds between streaming fetches |
| `stream_window_minutes` | `15` | 1–15 minutes; rolling retention window for stream points |
| `keep_latest_only` | `false` | Replace previous runs, snapshots, quarantine rows, and alerts on each new ingestion |
| `retention_minutes` | `0` | Delete data older than this window; `0` keeps history forever |

**Pull behavior**

- One-off pull: `POST /api/v1/datasets/{dataset_id}/pull` (JWT). Missing config returns `422`; upstream/network failures and invalid API JSON return `502`; oversized responses `413`; empty responses `422`.
- Streaming: enabled by default, pulls every `stream_interval_seconds`, validates changed payloads, and keeps the rolling window described below. The dashboard exposes a single **Start pull / Stop pull** toggle.
- The `auto_pull_enabled` / `auto_pull_minutes` fields remain accepted and stored for compatibility, but the minute timer no longer drives automatic pulls; streaming supersedes it. The legacy minute timer only runs when configured directly through the API with `stream_enabled=false` and `auto_pull_enabled=true`.

**JSON → CSV conversion**

| Input shape | Handling |
|---|---|
| Array of objects | One row per object; nested objects flattened with dot keys (`user.email`, `hourly.temperature_2m`) |
| Single object | One-row CSV (e.g. Binance `/api/v3/ticker/price`) |
| Object wrapping an array | Required array becomes rows; sibling envelope fields (e.g. `status`, `latitude`) are broadcast onto every row, never discarded |
| Array of arrays | A first row is treated as a header only when every cell is a distinct non-numeric, non-date label |
| Array of scalars | A single `value` column |
| Columnar objects of parallel arrays | Expanded into one row per index, including nested columnar blocks such as Open-Meteo `hourly` and root-level parallel arrays; metadata scalars and units are broadcast |
| Collisions after flattening | Literal `a.b` vs nested `a.b` values are kept; later columns get suffixes (`a.b`, `a.b_2`, …) |
| Nested lists | Stored as compact JSON strings; booleans become `true`/`false`; nulls become empty cells |

**Tracking and snapshots**

- Every run stores a `LiveSnapshot`: columns, up to 50 sampled rows, and the full column profile.
- `GET /api/v1/datasets/{dataset_id}/live` returns the latest snapshot, recent pulls, and retention policy.
- The dashboard **Live data tracking** card renders the latest sampled rows, a chart explicitly labeled as a **visual representation of data movement** — an interactive trend of the selected numeric column over the Last-15-min stream window (falling back to snapshot rows) — min/max/change stats, an accessible metric dropdown menu when multiple numeric columns exist (selecting a metric updates the chart immediately), hover crosshair/tooltip, and recent pulls. The menu stays usable while a stopped chart is frozen, and live updates defer DOM replacement while it is open, focused, or hovered so the dropdown never closes mid-selection.
- `GET /api/v1/datasets/{dataset_id}/live/stream` returns stream points oldest-first with the window tag, interval/window, latest quality status, and column list.
- Secrets: `auth_token` is never returned in any response. Public responses expose `auth_configured` + `auth_header`; on `PATCH`, omitting `auth_token` keeps the stored token and sending `""` clears it.

### 3. S3 trigger (`s3`)

- Configure `bucket` (required), plus optional `prefix` and `region` for reference/display.
- Creating the dataset generates a random `trigger_token` (`secrets.token_urlsafe(24)`), returned **only** in the owner-scoped `GET /api/v1/datasets/{dataset_id}` detail and shown in the dashboard with a copyable `curl` snippet and test dropzone.
- Your pipeline (for example, S3 event notification → Lambda) posts the object:

```bash
curl -X POST "http://localhost:8000/api/v1/triggers/s3/$DATASET_ID" \
  -H "X-Trigger-Token: $TRIGGER_TOKEN" \
  -F "file=@data.csv"
```

- Auth is the trigger token, not JWT, compared in constant time. Unknown dataset → `404`, non-S3 dataset → `403`, wrong/missing token → `401`.
- Supports `X-Idempotency-Key`, is rate-limited by the dataset owner, and records the run with source `s3`.
- DataGuard does **not** call AWS APIs or poll buckets itself; the external pipeline posts the file to this endpoint.

---

## Live Streaming and Retention

- **Rolling window:** stream-enabled API datasets pull every second by default and keep points from the configured window (default and maximum **Last 15 min**; range 1–15). Starting at 11:00, the window fills until 11:15, then the oldest minute expires as new points arrive.
- **Changed payloads only:** each fetched file is hashed (SHA-256). If the content hash matches the latest stream point, nothing is stored — static endpoints do not write duplicate rows or spam alerts every tick. The latest copy re-enters the window after it expires.
- **Points carry their run:** sampled rows from a changed payload become stream points linked to the validation run. Pruning a point deletes its linked run, snapshot, and quarantine rows with it, so history always matches the visible window. API runs older than the window are also deleted.
- **Dedupe and alert hygiene:** live-stream runs skip per-tick `QUALITY_FAIL` alert creation to avoid noise; the latest point's quality status and column profile stay attached to the run.
- **Failure backoff:** a failed fetch backs off for 15 seconds instead of hammering the endpoint every tick.
- **Start / Stop semantics:** **Stop pull** sets both `stream_enabled=false` and `auto_pull_enabled=false`; the scheduler re-checks the flag after any in-flight fetch and discards stale results, so a stop lands immediately. Badges and live pills turn red (**Data fetch stopped**), and the live tracking chart freezes with a “Frozen — data fetch stopped” overlay. **Start pull** resumes streaming and wakes the scheduler immediately (no 30s idle wait).
- **Retention policies:** editable in **Rules & Settings** and applied atomically after each ingestion, immediately on save, and on every heartbeat:
  - `keep_latest_only` replaces previous runs, snapshots, quarantine rows, and alerts on every new ingestion.
  - `retention_minutes` deletes anything older than the window (0 = keep forever; max 525,600).
  - Snapshot history is capped at the latest 30 snapshots per dataset.
- **Scheduler configuration:** `LIVE_PULL_TICK_SECONDS` bounds the idle sleep (default 30s); `LIVE_STREAM_SCHEDULER_ENABLED=false` disables automatic pulling entirely. One-off pulls and uploads remain available.

---

## Data Quality Profiles

Every validation computes a full-scan column profile stored on the snapshot (`column_profile`):

- Inferred type — boolean, integer, number, string — plus dominant-type share for consistency scoring.
- Null count and percentage, distinct count.
- Numeric min/max and max text length.
- Sample values, and top values with counts for columns with ≤ 20 distinct values (top 5).

`GET /api/v1/runs/{run_id}/data` serves a run's actual stored rows and column profile (`source`: `stream`, `snapshot`, or `unavailable`). Older snapshots without a stored profile are profiled from their sampled rows in the UI; databases created before column profiling get the additive `column_profile` column on startup.

### Core dimensions scorecard

The **Data Quality** tab and its Overview summary score the latest run across six dimensions, each with a definition, score/bar, status pill, and evidence line:

| Dimension | Basis |
|---|---|
| **Accuracy** | Share of rows fully conforming to the contract — a contract-conformance proxy (no external source of truth is configured) |
| **Completeness** | Required schema present + non-null rates for required columns (or overall null-cell rate when no required columns) |
| **Consistency** | Weighted share of values matching each column's dominant format/type |
| **Validity** | Regex/range rule failures; falls back to dominant type conformance when no validity rules exist |
| **Uniqueness** | Duplicate rate on configured unique columns (weakest link) |
| **Timeliness** | Freshness against the dataset's SLA interval |

The tab also shows KPIs (columns, rows scanned, null cells, columns with nulls, missing required columns, valid %), the schema/types/nulls table with per-column rule tags, configured quality rules with latest failure counts, and the SLA rule summary.

---

## Dashboard Guide

The frontend is a no-build single-page app served from `/` with hash routing. No CDN or bundler is required.

### Authentication and demo workspaces

- Login / register screen with optional one-click **Try a demo workspace**. Passwords are bcrypt-hashed; the JWT is stored in `localStorage` (`dataguard.token`, `dataguard.user`).
- New accounts start with **zero datasets, zero runs, zero alerts** — no seeded data or sample downloads.
- **Demo workspaces are persistent per device:**
  - `POST /api/v1/auth/demo` accepts an optional body `{"system_id": "<per-device-id>"}`. The web UI generates a persistent random UUID in `localStorage` (`dataguard.systemId`) and sends it; API clients that omit it fall back to their client IP.
  - The identity is hashed with SHA-256 into a deterministic email `demo-<hash>@demo.dataguard.local`; the returned user has `is_demo: true`, a random unusable password, and the sidebar shows a **Demo** badge.
  - The first visit creates an empty workspace. Returning from the same device/IP returns the **same workspace with its saved data** (datasets, runs, alerts, workspace settings). Different devices/IPs stay isolated.
  - Demo accounts expire after `DEMO_LOGIN_TTL_HOURS` (default 24h) from creation. Expired accounts are purged on startup and opportunistically on each demo login, cascading all owned data; the same device then starts empty again. Regular accounts are never purged.
  - *Creating* a new demo workspace is limited per client IP by `DEMO_LOGIN_MAX_PER_HOUR` (default 10/hour; 3600s window). Returning to an existing workspace does not consume quota. Exceeding it returns `429` + `Retry-After`.
  - `DEMO_LOGIN_ENABLED=false` disables the endpoint (`404`). The `@demo.dataguard.local` domain is reserved and rejected on normal registration (`422`).
  - Regular accounts keep their data persistently like demo accounts, without a TTL.
- Signing out clears the session; the device `systemId` remains so a later demo click returns to the saved demo workspace.

### Themes and UX

| Theme | Personality |
|---|---|
| **Midnight** (default) | Deep navy surfaces with cyan glow |
| **Daylight** | Bright, high-contrast light palette |
| **Ember** | Warm obsidian surfaces with amber glow |

- The theme picker lives in the auth card header and dashboard topbar; it is an accessible menu (`aria-haspopup`, `role="menu"`, `menuitemradio`, keyboard navigation, focus restore).
- The choice is stored in `localStorage` (`dataguard.theme`) and applied by an inline head script **before first paint**, so reloads never flash the wrong theme. Charts, badges, menus, and modals follow the selected tokens.
- Accessibility and polish: skip link, password show/hide toggle, `noscript` guidance, semantic labels, reduced-motion support, responsive sidebar drawer at ≤ 1024px, and social link-preview metadata.

### Global views

| View | What it shows |
|---|---|
| **Overview** | Workspace monitor: KPI cards (SLA compliance, datasets, active breaches, unresolved alerts, total runs), per-check performance cards, datasets table, compact recent runs, and open alerts with inline **Resolve**. |
| **History** | Every run across all sources with dataset/status filters, pagination (25 per page, **Load more**), and a run details modal with all three checks, failure breakdowns, stored rows/profile, and links to the dataset/inspector. |
| **Add dataset** | Three-step wizard: **Source** → **Details** (name, SLA interval with presets on non-upload sources, source-specific fields) → **Rules (optional)** (plain-English generator + editable manual builder). Manual-upload details can preview/upload a file immediately after creation. |

The sidebar lists every dataset with source type, latest status dot, and SLA/blocked badge. Each entry has a **⋮ menu** with **Rename** (modal → `PATCH`) and **Delete** (confirmation modal; deleting the open dataset returns to Overview). Account email and **Sign out** live at the bottom; there are no manual Refresh buttons.

### Dataset workspace

Each dataset has a slim header (name, badges, SLA/source summary, primary action — Start/Stop pull for API, Trigger setup for S3) and six tabs:

| Tab | Contents |
|---|---|
| **Overview** | KPIs (total/passed/warned/blocked runs, in quarantine, open alerts), source panel (upload dropzone, Live API pull panel, or S3 trigger panel), **Live streaming** newest-10-rows table, **Live data tracking** card, latest run with all three checks and failure breakdowns, recent runs, and open alerts. |
| **Data Quality** | Six-dimension scorecard, full column profile with inferred types, null counts/bars, distinct counts, ranges, sample/top values, missing required columns, configured rules with failure counts, and SLA rule summary. |
| **History** | This dataset's runs, filterable by status and paginated with **Load more**; click a run for full details. |
| **Inspector** | Quarantine rows filterable by run. Cards show row number, run status/time, pending/replayed state, failure reason chips, raw values, and actions: **Run details**, **Replay** (handled marker), copy row JSON, and **Replay all pending** (all runs or one run via `POST /quarantine/{dataset_id}/replay-all`). New rows appear within a second. |
| **Copilot** | The only Copilot entry point — scoped to this dataset, with per-dataset chat history and AI settings (BYOK) access. The dataset header is hidden here to give chat full height. |
| **Rules & Settings** | Rename, change SLA interval, edit rules (same builder/generator), edit source configuration (endpoint/auth/format, bucket/prefix/region, trigger token + copy), configure retention (`keep_latest_only`, `retention_minutes`), and delete the dataset. Deleting purges every owned row explicitly children-first (stream points, snapshots, quarantine, alerts, runs) and clears cached UI state. |

### Live updates and interaction

- The dashboard auto-refreshes every second (live panels update in place; scroll position is preserved). Ticks pause while the tab is hidden, a modal or sidebar menu is open, the pointer rests on a control, a form/chat/settings/wizard view is active, a file picker is open, or a request is in flight.
- Run details open from any run row or check card and show metadata, all three checks, failure summary, stored rows/profile, and links to inspector/dataset.
- Toasts appear bottom-right for success and errors (`401`, `409`, `413`, `422`, `429`, `502`, etc.); `Escape` closes modals; scroll resets on route/wizard changes; reduced-motion preferences are respected.

---

## SLA Heartbeat and Alerts

- Each dataset has `sla_interval_minutes` (1–525,600). `last_ingested_at` updates on every ingest/pull/trigger, including runs whose status is `BLOCKED`.
- A background task runs every `SLA_HEARTBEAT_SECONDS` (default 60s). When a dataset's last ingestion is older than its interval, an atomic conditional `UPDATE` flips `is_sla_breached` from `false` to `true` and creates exactly one `FRESHNESS_BREACH` alert — safe across concurrent workers.
- The same heartbeat sweeps every dataset's retention policy (time-based deletes, keep-latest-only cleanup, snapshot history cap).
- A dataset is shown as breached (`healthy: false`) when `is_sla_breached` is true **or** its latest run overall status is `BLOCKED`.
- SLA compliance = non-breached datasets / total datasets (100% when there are no datasets).
- Any new ingest/pull/trigger resets `is_sla_breached = false` and auto-resolves open `FRESHNESS_BREACH` alerts for that dataset. `QUALITY_FAIL` alerts stay open until resolved manually.
- Upload, manual pull, and S3 runs create `QUALITY_FAIL` alerts for overall `WARNED` and `BLOCKED` runs; the message includes invalid/total counts, top failure labels (or missing columns), and all three check verdicts.
- If `WEBHOOK_URL` is set, each freshness breach POSTs a Slack/Discord-compatible JSON payload (`text`, `content`, `dataset`, `source_type`).
- `GET /api/v1/sla/status` is cached per user for `SLA_CACHE_TTL_SECONDS` (default 30s) with `X-Cache: HIT|MISS`. Ingestion, dataset changes, and alert resolution invalidate the cached snapshot.

---

## AI Copilot and BYOK

### Rule generator — `POST /api/v1/ai/generate-contract`

- Input: `{"description": "Required columns id, email, age. Email must be valid and not null. Age between 0 and 120. id must be unique."}`
- Output: `{"rule_config": {...}, "source": "llm"|"rules", "explanation": "..."}`.
- Generated rules are validated against the same `RuleConfig` schema (RE2-compatible regexes, finite ranges, referenced columns auto-required). Unparseable descriptions return `422`.
- Uses the user's BYOK config or the server `LLM_*` key when available; otherwise (or when the model response is unusable) falls back to a deterministic local parser so plain-English rules work with no key at all.
- Exposed in the wizard and Rules & Settings as **Describe rules in plain English → Generate rules**, followed by an editable manual builder.

### Copilot — `POST /api/v1/ai/chat`

- Input: `{"message": "...", "dataset_id": "optional-uuid"}`. Output: `{"answer": "...", "tools_used": [{name, arguments, summary}], "source": "llm"|"unavailable"}`.
- **AI-only:** chat answers through the user's BYOK key or server `LLM_*` key. Without either, it replies that AI is not configured and points to AI settings — it never invents a local rules-engine answer. Provider failures surface as an unavailable message.
- When `dataset_id` is supplied, ownership is verified first and **every tool and the SLA snapshot are restricted to that dataset**. The dashboard exposes Copilot only inside a dataset tab and keeps separate chat history per dataset.
- Tools are validated, read-only, and scoped to the authenticated user (the model never supplies `user_id`):

| Tool | Returns |
|---|---|
| `get_dataset_sla_stats` | SLA compliance, breaches, unresolved alerts, per-check metrics, per-dataset freshness/latest status |
| `get_recent_failed_runs` | Recent WARNED/BLOCKED runs with failure summaries and all-three-check verdicts |
| `get_quarantine_samples` | Recent quarantined rows with row number, failure reason, and raw values |
| `get_column_profile` | Latest schema per dataset: column names, inferred types, null counts/percentages (worst first), distinct counts, ranges, sample/top values |

### BYOK providers and security

- Providers (official model pickers; base URLs are automatic and read-only in the UI, with `base_url` still API-configurable for proxies):

| Provider | Wire format |
|---|---|
| OpenAI | OpenAI-compatible `POST {base}/chat/completions` |
| Google Gemini | OpenAI-compatible endpoint |
| Claude (Anthropic) | Native `POST {base}/messages` with `x-api-key` / `anthropic-version` and `tool_use` blocks |
| Groq | OpenAI-compatible endpoint |
| NVIDIA | OpenAI-compatible endpoint |
| DeepSeek | OpenAI-compatible endpoint |

- Endpoints: `GET /api/v1/ai/byok` (masked status + provider registry), `PUT /api/v1/ai/byok` (save provider/model/base URL + optional key), `DELETE /api/v1/ai/byok` (remove), `POST /api/v1/ai/byok/test` (one tiny probe returning latency or the upstream error).
- An API key is required to save BYOK settings (`422` without one unless a key is already stored); on updates, omitting the key keeps it, and `clear_key: true` removes it.
- Keys are **Fernet-encrypted at rest** with a key derived from `JWT_SECRET`, scoped to the user, never returned by the API (only a masked last-4 hint), and only sent to the chosen provider.
- One saved key powers every dataset's Copilot chat and rule generation for that user — no per-chat setup. Resolution order: **user BYOK → server env key (`LLM_*`) → unavailable**.
- The Copilot header, status pill, and message attribution show the active registry AI name (`provider · model`, e.g. `Groq · openai/gpt-oss-120b`).

---

## Security and Isolation

- **Auth:** email/password registration and login; bcrypt password hashing via passlib with direct bcrypt/PBKDF2 fallbacks; passwords over 72 bytes are rejected; constant-time trigger-token comparison; HS256 JWT (`JWT_EXPIRE_MINUTES`, default 12h). No refresh tokens or password-reset endpoints.
- **Demo workspaces:** stable per-device (`system_id`) or per-IP identity hashed into a deterministic demo email; random never-exposed password; first visit empty; returning visits recover saved data; no shared credentials; creation rate-limited per IP; TTL purge on startup and each demo login; reserved `@demo.dataguard.local` domain. See [Authentication and demo workspaces](#authentication-and-demo-workspaces).
- **Isolation:** every dataset, run, quarantine row, alert, SLA snapshot, Copilot tool call, and S3 trigger is scoped to its owner. Cross-user IDs return `404` (never `403`, which would leak existence). Dataset names are unique per owner (`409` on duplicates).
- **Secrets:** Live API `auth_token` is never returned (only `auth_configured` + `auth_header`); S3 `trigger_token` only in the owner's dataset detail; BYOK keys encrypted and masked; passwords and JWT secrets are never logged.
- **Outbound requests:** Live API pulls fetch the configured `http(s)` URL server-side and follow redirects. There is no private-IP allow/deny list; in shared or multi-tenant deployments restrict egress or limit access to trusted users.
- **Upload safety:** suffix allow-list (`.csv`, `.parquet`, `.json`), bounded streaming copy (`MAX_UPLOAD_MB`), lazy Polars scan, quarantine materialisation capped by `MAX_QUARANTINE_ROWS`.
- **Rate limiting and cache:** in-memory per-process by default; set `REDIS_URL` for shared sliding-window rate limits, idempotency cache, and SLA cache across instances. The app degrades to memory fallback if Redis is unreachable. Rate limits are enforced before ownership checks and idempotent replays, so replayed retries still consume budget.
- **CORS:** same-origin by default; the bundled UI uses relative `/api/v1` URLs. Set `CORS_ORIGINS` to allow other origins.
- **Frontend hardening:** SPA responses send `Cache-Control: no-cache`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: strict-origin-when-cross-origin`. No Content-Security-Policy is set while the no-build UI uses inline event handlers.
- **Schema management:** tables are created with SQLAlchemy `create_all` on startup; there is no migration tool. Schema changes require a fresh database or manual migration (additive startup upgrades exist for a couple of columns, e.g. `column_profile`).

---

## API Reference

Base URL: `/api/v1`. Authenticated endpoints expect `Authorization: Bearer <JWT>`. Every resource is owner-scoped; foreign IDs return `404`.

### Health and authentication

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `GET` | `/health` (root, not `/api/v1`) | — | Liveness, database/cache status, cache counters |
| `POST` | `/auth/register` | — | Create account (`email`, `password` ≥ 8 chars and ≤ 72 bytes) → JWT + user |
| `POST` | `/auth/login` | — | Login → JWT + user |
| `POST` | `/auth/demo` | — | Get or create this device/IP's demo workspace (`system_id` optional) → JWT + user; `404` when disabled, `429` on per-IP creation limit |

### Datasets and ingestion

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `POST` | `/datasets/register` | JWT | Create dataset (`name`, `source_type`, `source_config`, `sla_interval_minutes`, `rule_config`) |
| `GET` | `/datasets` | JWT | List datasets with latest run status and check outcomes |
| `GET` | `/datasets/{id}` | JWT | Dataset detail: counts, latest run, health, `trigger_token` for S3 only |
| `PATCH` | `/datasets/{id}` | JWT | Update name, SLA interval, rule config, or source config (unknown fields → `422`) |
| `DELETE` | `/datasets/{id}` | JWT | Permanently delete dataset and all owned rows children-first (`204`) |
| `POST` | `/ingest/{id}` | JWT | Upload CSV/Parquet/JSON (`multipart file`) and validate |
| `POST` | `/datasets/{id}/pull` | JWT | Fetch the configured Live data API URL and validate |
| `POST` | `/triggers/s3/{id}` | `X-Trigger-Token` | Event-driven S3-trigger ingest (`multipart file`) |

### Runs, live views, SLA, quarantine, and alerts

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `GET` | `/datasets/{id}/live` | JWT | Latest sampled snapshot, recent pulls, retention policy |
| `GET` | `/datasets/{id}/live/stream` | JWT | Rolling stream window: points oldest-first, tag, interval/window, latest quality status |
| `GET` | `/runs` | JWT | Run history; query `dataset_id`, `status`, `limit` (1–200, default 50), `offset` → `RunPage` |
| `GET` | `/runs/{run_id}/data` | JWT | Stored rows + column profile for a run (`stream`, `snapshot`, or `unavailable`) |
| `GET` | `/sla/status` | JWT | SLA snapshot (compliance, breaches, alerts, runs, `check_metrics`, datasets); cached with `X-Cache` |
| `GET` | `/quarantine/{dataset_id}` | JWT | Quarantine rows; query `run_id`, `limit` (1–200), `offset` → `QuarantinePage` |
| `POST` | `/quarantine/{row_id}/replay` | JWT | Mark one quarantined row as replayed |
| `POST` | `/quarantine/{dataset_id}/replay-all` | JWT | Mark all pending rows (optional query `run_id`) as replayed → `ReplayAllOut` |
| `GET` | `/alerts` | JWT | Alerts; query `dataset_id`, `resolved` (true/false), `limit` (default 100, max 200) |
| `PATCH` | `/alerts/{id}/resolve` | JWT | Mark an alert resolved |

### AI and BYOK

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `POST` | `/ai/generate-contract` | JWT | Convert plain English into a validated `RuleConfig` |
| `POST` | `/ai/chat` | JWT | Ask the Copilot; optional `dataset_id` scopes tools and SLA snapshot |
| `GET` | `/ai/byok` | JWT | Masked BYOK/env status + provider registry |
| `PUT` | `/ai/byok` | JWT | Save provider, model, base URL, and/or API key |
| `DELETE` | `/ai/byok` | JWT | Remove the user's BYOK key and provider settings |
| `POST` | `/ai/byok/test` | JWT | Probe the effective provider/model/key and return latency or error |

### Headers, rate limits, and errors

- **`X-Idempotency-Key`** on ingest, pull, and S3 trigger: max 128 characters, no control characters. Keys are namespaced by user + dataset and SHA-256 hashed in storage. A repeated key returns the stored original run with `200`, `X-Idempotency-Replayed: true`, and no second run or alert. Replay survives cache expiry via a database lookup.
- **Ingest rate limit:** per user across ingest, pull, and S3 trigger (default 60 requests / 60s, configurable). Responses include `X-RateLimit-Remaining`; `429` includes `Retry-After`. It is checked **before** ownership and idempotent replay.
- **Demo login headers:** `X-Demo-Workspace: true`, `X-Demo-TTL-Hours`, and `X-RateLimit-Remaining`; `429` includes `Retry-After`.
- **Common errors:** `{"detail": "message"}`. `401` bad credentials/expired JWT/invalid trigger token; `403` non-S3 dataset on trigger; `404` not found, not owned, or demo disabled; `409` duplicate email or dataset name; `413` file too large; `422` schema/rule/upload/validation errors (with an `errors` array of `{loc, msg, type}`); `429` rate limit; `502` upstream fetch failure.

<details>
<summary><strong>Response shapes</strong></summary>

- **`IngestResult`** (returned by ingest/pull/trigger, `201`): run `id`, `dataset_id`, `dataset_name`, `source_type` (actual trigger source), `status` (overall = Balanced), `total_rows`, `valid_rows`, `invalid_rows`, `execution_ms`, `quarantined_rows`, `quarantine_truncated`, `failure_summary`, `checks` (three `CheckOutcome` objects with `key`, `name`, `description`, `status`, `total_rows`, `valid_rows`, `invalid_rows`, `hard_failures`, `soft_failures`, `failure_summary`), `created_at`, `idempotency_key`, `idempotent_replay`.
- **`DatasetOut`**: `id`, `name`, `source_type`, secret-free `source_config`, `sla_interval_minutes`, `rule_config`, `last_ingested_at`, `is_sla_breached`, `created_at`, `latest_run_status`, `last_run_at`, `latest_checks`.
- **`DatasetDetailOut`** adds `trigger_token` (S3 only), `latest_run`, `run_count`, `passed_runs`, `warned_runs`, `blocked_runs`, `quarantine_count`, `open_alert_count`, `healthy`, `breached`.
- **`SLAStatusOut`**: `compliance_pct`, `total_datasets`, `compliant_datasets`, `active_breaches`, `unresolved_alerts`, `total_runs`, `blocked_runs`, `check_metrics` (`strict`/`balanced`/`baseline` with `passed`, `warned`, `blocked`, `no_runs`), `datasets`, `generated_at`, `cache_ttl_seconds`.
- **`LiveSnapshotOut`**: `id`, `run_id`, `status`, `total_rows`, `valid_rows`, `invalid_rows`, `columns`, `rows`, `column_profile`, `created_at`.

</details>

---

## Walkthrough with curl

```bash
BASE=http://localhost:8000/api/v1

# 1. Create an account and capture the token
TOKEN=$(curl -s -X POST "$BASE/auth/register" \
  -H "Content-Type: application/json" \
  -d '{"email":"you@example.com","password":"password123"}' \
  | python -c "import sys,json;print(json.load(sys.stdin)['access_token'])")
AUTH="Authorization: Bearer $TOKEN"

# 2. Create an upload dataset with rules (rules are optional)
DATASET_ID=$(curl -s -X POST "$BASE/datasets/register" -H "$AUTH" \
  -H "Content-Type: application/json" -d '{
    "name": "orders_upload",
    "source_type": "upload",
    "sla_interval_minutes": 60,
    "rule_config": {
      "required_columns": ["id", "email", "age"],
      "non_null_columns": ["email"],
      "unique_columns": ["id"],
      "regex_rules": {"email": "^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$"},
      "numeric_ranges": {"age": {"min": 0, "max": 120}}
    }
  }' | python -c "import sys,json;print(json.load(sys.stdin)['id'])")

# 3. Upload a file (optionally with an idempotency key)
curl -s -X POST "$BASE/ingest/$DATASET_ID" -H "$AUTH" \
  -H "X-Idempotency-Key: orders-2026-12-17" \
  -F "file=@orders.csv" | python -m json.tool

# 4. Inspect the dataset, its runs, and quarantined rows
curl -s "$BASE/datasets/$DATASET_ID" -H "$AUTH" | python -m json.tool
curl -s "$BASE/runs?dataset_id=$DATASET_ID&status=BLOCKED" -H "$AUTH" | python -m json.tool
curl -s "$BASE/quarantine/$DATASET_ID" -H "$AUTH" | python -m json.tool

# 5. Mark quarantined rows replayed (one row or all pending)
curl -s -X POST "$BASE/quarantine/$ROW_ID/replay" -H "$AUTH" | python -m json.tool
curl -s -X POST "$BASE/quarantine/$DATASET_ID/replay-all" -H "$AUTH" | python -m json.tool

# 6. Update settings/rules (source_type is immutable; omitted auth_token is kept)
curl -s -X PATCH "$BASE/datasets/$DATASET_ID" -H "$AUTH" \
  -H "Content-Type: application/json" \
  -d '{"name":"orders_v2","sla_interval_minutes":30,"rule_config":{}}'

# 7. Live data API dataset and one-off pull
API_ID=$(curl -s -X POST "$BASE/datasets/register" -H "$AUTH" \
  -H "Content-Type: application/json" -d '{
    "name": "live_orders", "source_type": "api", "sla_interval_minutes": 15,
    "source_config": {"endpoint_url": "https://example.com/feed.csv", "format": "auto",
                      "auth_header": "X-API-Key", "auth_token": "secret",
                      "stream_enabled": false}
  }' | python -c "import sys,json;print(json.load(sys.stdin)['id'])")
curl -s -X POST "$BASE/datasets/$API_ID/pull" -H "$AUTH" | python -m json.tool

# 8. S3 trigger dataset and token-authenticated ingest
S3_ID=$(curl -s -X POST "$BASE/datasets/register" -H "$AUTH" \
  -H "Content-Type: application/json" -d '{
    "name": "s3_events", "source_type": "s3", "sla_interval_minutes": 60,
    "source_config": {"bucket": "acme-raw", "prefix": "orders/", "region": "ap-south-1"}
  }' | python -c "import sys,json;print(json.load(sys.stdin)['id'])")
TRIGGER_TOKEN=$(curl -s "$BASE/datasets/$S3_ID" -H "$AUTH" \
  | python -c "import sys,json;print(json.load(sys.stdin)['trigger_token'])")
curl -s -X POST "$BASE/triggers/s3/$S3_ID" \
  -H "X-Trigger-Token: $TRIGGER_TOKEN" -F "file=@events.csv" | python -m json.tool

# 9. SLA snapshot, alerts, Copilot, cleanup
curl -s "$BASE/sla/status" -H "$AUTH" | python -m json.tool
curl -s "$BASE/alerts?resolved=false" -H "$AUTH" | python -m json.tool
curl -s -X POST "$BASE/ai/chat" -H "$AUTH" -H "Content-Type: application/json" \
  -d "{\"message\":\"Why did this dataset fail?\",\"dataset_id\":\"$DATASET_ID\"}" | python -m json.tool
curl -s -X DELETE "$BASE/datasets/$S3_ID" -H "$AUTH" -o /dev/null -w "%{http_code}\n"
```

---

## Configuration

All settings are environment variables (or `.env`); every one has a working default.

| Variable | Default | Notes |
|---|---|---|
| `ENVIRONMENT` | `local` | `local`/`dev` or deployment name (`docker`, `production`) |
| `DEBUG` | `false` | Enables reload when launching `app/main.py` |
| `DATABASE_URL` | `sqlite+aiosqlite:///./dataguard.db` | `postgres://` and `postgresql://` are normalised to `postgresql+asyncpg://`; `sqlite://` becomes `aiosqlite` |
| `REDIS_URL` | empty | Empty → in-memory cache/rate limiter/idempotency; set for shared state across instances |
| `PORT` | `8000` | Server port |
| `JWT_SECRET` | dev placeholder | **Change for any shared deployment**; also derives the BYOK encryption key |
| `JWT_ALGORITHM` / `JWT_EXPIRE_MINUTES` | `HS256` / `720` | Token signing |
| `CORS_ORIGINS` | empty | Comma-separated allowed origins; empty = same-origin only |
| `SLA_HEARTBEAT_SECONDS` | `60` | Freshness + retention sweep interval |
| `SLA_CACHE_TTL_SECONDS` | `30` | Per-user SLA snapshot cache TTL |
| `LIVE_PULL_TICK_SECONDS` | `30` | Max idle sleep of the live scheduler (streaming datasets wake it sooner) |
| `LIVE_STREAM_SCHEDULER_ENABLED` | `true` | Master switch for automatic live pulling |
| `RATE_LIMIT_MAX_REQUESTS` / `RATE_LIMIT_WINDOW_SECONDS` | `60` / `60` | Per-user ingest/pull/trigger limit |
| `IDEMPOTENCY_TTL_SECONDS` | `86400` | Cache TTL for replay payloads (DB replay still works after) |
| `MAX_UPLOAD_MB` | `100` | Upload and API-pull size limit |
| `MAX_QUARANTINE_ROWS` | `10000` | Stored per run; `quarantine_truncated` flags overflow |
| `DEMO_LOGIN_ENABLED` | `true` | Enables `POST /auth/demo`; `false` → `404` |
| `DEMO_LOGIN_TTL_HOURS` | `24` | Demo workspace lifetime from creation; purged on startup + each demo login |
| `DEMO_LOGIN_MAX_PER_HOUR` | `10` | Per-client-IP new workspace creation limit per hour |
| `LLM_API_KEY` / `LLM_BASE_URL` / `LLM_MODEL` | empty / `https://api.groq.com/openai/v1` / `openai/gpt-oss-120b` | Optional server-level AI key; per-user BYOK overrides it; empty = Copilot unavailable (rule generator falls back locally) |
| `WEBHOOK_URL` | empty | Optional Slack/Discord-compatible freshness-breach webhook |

### Deployment notes

- **Docker image:** defaults to SQLite at `sqlite+aiosqlite:////data/dataguard.db` with a `/data` volume, runs as non-root `dataguard` (UID 10001), and includes a `/health` healthcheck. `docker-compose.yml` wires PostgreSQL 16 and Redis 7.
- **Behind a proxy/load balancer:** the container command uses `--proxy-headers --forwarded-allow-ips=*` so per-IP demo limiting sees `X-Forwarded-For`. Only safe when the proxy is the sole ingress — enforce that at the network/security-group layer.
- **Single worker:** the SLA heartbeat and live-pull scheduler run in the app lifespan. Keep desired count / workers at 1 until these loops are moved to a dedicated worker process. State itself (DB, optional Redis) is shared.
- **PostgreSQL / Redis:** set `DATABASE_URL` to a Postgres URL and optionally `REDIS_URL`; no code changes needed. On Render/Railway/Heroku-style hosts, `postgres://` URLs are normalised automatically.
- **Public demo:** set `ENVIRONMENT=production`, a long random `JWT_SECRET`, lower `MAX_UPLOAD_MB`, keep `DEMO_LOGIN_ENABLED=true` with a conservative `DEMO_LOGIN_MAX_PER_HOUR`, and restrict outbound egress for Live API pulls.

---

## Project Structure

```text
dataguard/
├── app/
│   ├── main.py                  # FastAPI app, error handlers, /health, lifespan workers, static SPA + headers
│   ├── api/v1/routes.py         # All /api/v1 endpoints (auth, datasets, ingest, triggers, runs, live, SLA, quarantine, alerts, AI)
│   ├── core/
│   │   ├── config.py            # Pydantic settings + URL normalisation + validation
│   │   ├── database.py          # Async engine/session, SQLite/Postgres portability
│   │   ├── cache.py             # Memory/Redis cache, sliding-window rate limiter, idempotency store
│   │   └── security.py          # bcrypt/PBKDF2 hashing, timing-equalised login, JWT
│   ├── models/db.py             # User, Dataset, IngestionRun, LiveSnapshot, LiveStreamPoint, QuarantineRow, SlaAlert
│   ├── schemas/contracts.py     # Pydantic request/response contracts
│   └── services/
│       ├── validator.py         # Streaming Polars engine, Strict/Balanced/Baseline checks, column profiles
│       ├── ingestion.py         # Persist runs/snapshots/quarantine/alerts, retention, idempotent replay lookup
│       ├── sources.py           # Bounded httpx fetch + lossless JSON→CSV conversion
│       ├── live_scheduler.py    # Per-second stream loop, content-hash dedupe, rolling-window pruning, wake signal
│       ├── sla.py               # SLA snapshot + per-check metrics
│       ├── sla_worker.py        # Atomic freshness heartbeat + retention sweep + webhook
│       ├── demo.py              # Deterministic demo identity, create + TTL purge expired workspaces
│       ├── llm_providers.py     # Provider registry, Fernet BYOK storage, OpenAI-compatible + Anthropic translation
│       └── ai_agent.py          # Rule generator (LLM + local fallback) + AI-only scoped Copilot
├── frontend/
│   ├── index.html               # Auth screen + app shell + theme pre-paint script + social metadata
│   ├── styles.css               # Midnight/Daylight/Ember theme tokens, components, responsive + reduced-motion rules
│   └── app.js                   # ES6 state, hash router, views, wizard, inspector, stream polling, chat, API client
├── docs/screenshots/            # README screenshots
├── scripts/benchmark.py         # Standalone Polars validation benchmark (no server needed)
├── tests/
│   ├── conftest.py              # Temp SQLite DB, test client, fixtures
│   ├── test_api.py              # Auth, demo, validation, idempotency, SLA, rate limits, AI fallback
│   └── test_sources_history.py  # API/S3 sources, JSON conversion, live streaming, BYOK, history, retention, isolation
├── Dockerfile / docker-compose.yml
├── .env.example
├── requirements.txt
├── ruff.toml / pytest.ini
└── start.sh
```

---

## Testing and Benchmark

```bash
ruff check .
python -m pytest -q
python scripts/benchmark.py --rows 1000            # quick smoke
python scripts/benchmark.py --rows 250000          # full benchmark
```

The test suite — **55 tests**, all passing — runs against a temporary SQLite database with the LLM disabled, a high rate limit, and a long heartbeat interval. Coverage includes:

- Health, register/login, duplicate email, unauthorized access, password hashing (including the 72-byte boundary), empty workspaces, and the reserved demo domain.
- Demo login: deterministic per-device/IP identity, isolated empty first workspaces, returning device recovers saved data, `is_demo` flag and response headers, per-IP creation rate limiting (`429`), disabled mode (`404`), and TTL purge with cascade while regular accounts are kept.
- Every run evaluates all three checks; Strict/Balanced/Baseline verdicts; missing required columns; exact 2% soft-failure tolerance (`WARNED`) and > 2% (`BLOCKED`); hard failures; clean runs; optional rules; empty/header-only files; Parquet parity.
- Idempotent replay (no double counting/alerts), upload and contract validation errors, strict cross-user isolation across every resource.
- SLA cache `HIT`/`MISS`, alert resolution, state-tracked deduplicated freshness breaches, ingest rate limiting (`429` + `Retry-After`).
- Rule generator fallback, AI-only chat unavailable without a key, Copilot tool validation and dataset scoping.
- Live API config validation + secret masking, S3 trigger token auth + ingest, API pull success/auth failure/error mapping, JSON→CSV conversion (single object, nested arrays, wrapped arrays, array-of-arrays, columnar parallel arrays, invalid JSON, lossless sibling broadcast, flattened-collision suffixes, numeric/data-row header guard), and JSON manual uploads.
- Live tracking snapshots + isolation, full-scan column profiles (upload + API pull), streaming master-stop semantics, failure backoff, live-stream cycle (store/dedupe/rolling-window prune) + stream endpoint + run data endpoint.
- Keep-latest-only replacement + time-based retention sweep, `PATCH` settings/rules/secrets, S3 `PATCH` + permanent-purge `DELETE`, run history filters/pagination/ordering, dataset detail counts, replay-all, dataset-scoped Copilot, BYOK CRUD/masking/isolation/local-provider chat, and Anthropic request/response translation.

Benchmark example (250,000 rows, 11.0 MB, 0.5% soft-invalid, Python 3.14.11 + Polars 2.1.0 on this machine — numbers vary by hardware):

| Overall | Strict | Balanced | Baseline | Rows | Valid | Invalid | Quarantined | Engine ms | Wall ms | Rows/s | Process RSS |
|---|---|---|---|---|---|---|---|---|---|---|---|
| WARNED | BLOCKED | WARNED | PASSED | 250,000 | 248,750 | 1,250 | 1,250 | 1062.7 | 1063.1 | 235,153 | 250.3 MB |

`scripts/benchmark.py` accepts `--rows`, `--invalid-pct`, and `--keep PATH` to write the generated CSV. It evaluates all three checks in one pass and needs no server or database.

---

## Design Notes

- **Why all three checks?** Evaluating Strict, Balanced, and Baseline in the same pass costs no extra scan while showing what each policy would have decided. Overall status follows Balanced: hard integrity failures always block, small amounts of soft noise warn, clean data passes.
- **Balanced threshold:** soft failures are `NOT_NULL` and `RANGE`; hard failures are schema, uniqueness, and regex. At most 2% soft-failing rows → `WARNED`; above 2% → `BLOCKED`. Strict blocks on any invalid row.
- **Empty/header-only files:** blocked by all three checks (`ROW_COUNT(0)`) — a zero-row batch is treated as a pipeline failure.
- **Quarantine on WARNED:** warned runs still isolate invalid rows so they can be inspected or replayed after correction.
- **Replay semantics:** `POST /quarantine/{row_id}/replay` and replay-all are operator handled markers; they do not re-ingest data. Re-send a corrected file to create a new run.
- **Idempotency scope:** client keys are namespaced by user + dataset and hashed, so the same key can be reused safely across datasets/users. A replay returns the original run and still counts toward rate limits.
- **No fake data:** every new account and first-time demo workspace starts empty. There is no demo seeding, sample CSV download, or pre-populated dataset.
- **Persistent demos without accounts:** deterministic hashing of the device `system_id` (or IP fallback) gives each visitor a stable, isolated workspace until TTL expiry while keeping raw device IDs/IPs out of stored emails.
- **AI-only chat, local-first generator:** Copilot never answers without a configured AI key (BYOK or env) — no invented local answers. The rule generator deliberately keeps its deterministic parser fallback so plain-English rules work offline and without a key.
- **S3 trigger design:** this project does not call AWS APIs or poll buckets; an external pipeline (e.g. S3 event notification → Lambda) posts the object to the token-authenticated trigger endpoint. Bucket/prefix/region are stored for reference and display.
- **In-process schedulers:** the SLA heartbeat and live scheduler are simple asyncio background tasks inside the app lifespan. They work well in a single process; moving to multiple replicas requires extracting them into a dedicated worker.

---

## License

MIT — see [LICENSE](LICENSE). Copyright © 2026 trinay126.
