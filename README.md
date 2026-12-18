<div align="center">

# DataGuard

### Data Quality & SLA Monitoring Engine

![License](https://img.shields.io/badge/license-MIT-blue) ![Python](https://img.shields.io/badge/python-3.11%2B-blue) ![FastAPI](https://img.shields.io/badge/FastAPI-0.141-teal) ![Tests](https://img.shields.io/badge/tests-55%20passing-brightgreen)

**Validate every ingestion. Quarantine what fails. Know your SLA — live.**

<img src="docs/screenshots/dashboard-stopped.png" alt="DataGuard dataset dashboard with pulling stopped" width="920">

</div>

DataGuard is a full-stack data reliability service. Every ingestion — a manual upload, a **Live data API** pull (CSV, Parquet, or JSON converted to CSV automatically), or an **S3 trigger** — is streamed to disk and validated with Polars against **all three checks (Strict, Balanced, Baseline)** in one pass. Failing rows are quarantined with exact reasons, live data tracking shows the latest pulled rows and trend, previous data can be replaced on each pull or aged out by retention settings, freshness SLAs are tracked by a stateful background heartbeat, and an **AI Copilot** explains failures through validated, user-scoped tools.

| Capability | Highlights |
|---|---|
| **Validation** | Strict / Balanced / Baseline checks in one Polars pass; the Balanced gate decides overall status; invalid rows quarantined with exact failure reasons and one-click replay |
| **Live streaming** | Per-second pulls into a rolling Last-15-min window (payload-hash dedupe, automatic pruning), newest-10 live table and trend chart; Stop turns tags red (“Data fetch stopped”) and freezes the chart |
| **Ingestion sources** | Manual upload (CSV / Parquet / JSON), Live data API (lossless JSON→CSV conversion included), and token-authenticated S3 trigger |
| **AI Copilot** | BYOK for OpenAI, Gemini, Claude, Groq, NVIDIA, and DeepSeek — Fernet-encrypted per user, masked in every response, one save powers every dataset chat and the rule generator |
| **Platform hardening** | JWT auth, isolated demo workspaces, sliding-window rate limiting, idempotent ingest replay, permanent child-first dataset purge, cache hit/latency telemetry on `/health` |

> **Try it:** run `./start.sh`, open <http://localhost:8000>, and click **Try a demo workspace** — a fresh, empty, isolated workspace, no sign-up needed.

### Screenshots

| Live tracking, frozen on stop | Copilot with a connected model |
|---|---|
| <img src="docs/screenshots/chart-frozen.png" width="100%"> | <img src="docs/screenshots/copilot.png" width="100%"> |
| **S3 trigger panel** | **Sidebar dataset menu (Rename / Delete)** |
| <img src="docs/screenshots/s3-trigger.png" width="100%"> | <img src="docs/screenshots/sidebar-menu.png" width="100%"> |

- **Backend:** FastAPI, SQLAlchemy 2 async, Polars, Pydantic v2, optional Redis, SQLite by default.
- **Frontend:** vanilla HTML5 / CSS3 / ES6 (no build step), dark theme, relative `/api/v1` base.
- **Deployable anywhere:** zero-infrastructure locally; PostgreSQL + Redis + Docker for shared deployments.
- **No fake data:** new workspaces start empty. There is no demo seeding, no sample CSV downloads, and no pre-populated datasets. The one-click demo login creates a fresh, empty, isolated workspace per visitor.

---

## Contents

- [Architecture](#architecture)
- [Quick start](#quick-start)
- [How validation works](#how-validation-works)
- [Data sources](#data-sources)
- [Dashboard guide](#dashboard-guide)
- [API reference](#api-reference)
- [Walkthrough with curl](#walkthrough-with-curl)
- [AI Copilot and rule generator](#ai-copilot-and-rule-generator)
- [SLA heartbeat and alerts](#sla-heartbeat-and-alerts)
- [Security, isolation, and limits](#security-isolation-and-limits)
- [Configuration](#configuration)
- [Project structure](#project-structure)
- [Tests and benchmark](#tests-and-benchmark)
- [Design notes](#design-notes)
- [License](#license)

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        U[Manual upload<br/>CSV · Parquet · JSON]
        A[Live data API<br/>per-second streaming]
        S[S3 trigger<br/>token-authenticated]
    end
    U --> ING[Ingestion<br/>streamed to temp file]
    A --> ING
    S --> ING
    ING --> VAL[Polars validation<br/>Strict · Balanced · Baseline]
    VAL --> RUN[Run + snapshot<br/>+ column profile]
    VAL --> Q[Quarantine rows]
    RUN --> SLA[SLA heartbeat<br/>alerts + retention]
    SCH[Live scheduler<br/>rolling 15-min window] -.->|changed payloads| VAL
    A -.-> SCH
    CP[Copilot chat<br/>per-dataset, AI-only] -->|read-only tools| RUN
    CP --> Q
    CP -.->|BYOK / env key| LLM[OpenAI · Gemini · Claude<br/>Groq · NVIDIA · DeepSeek]
    UI[Dashboard SPA<br/>1s auto-refresh] -->|REST / JSON| API[FastAPI]
    API --> ING
```

- **Stateless API + shared state when scaled:** all durable state lives in the database and the cache layer (in-memory locally, Redis when `REDIS_URL` is set), so workers can be added horizontally; the per-second scheduler and SLA heartbeat run in the app lifespan.
- **One validation pass, three verdicts:** every run stores Strict, Balanced, and Baseline outcomes side by side; Balanced decides the headline status.
- **Streaming writes are pruned continuously:** stream points carry their run, so window expiry deletes points, runs, snapshots, and quarantine together — history always matches the visible window.

---

## Quick start

Requires Python 3.11+ (tested on 3.11 in Docker and 3.14 locally).

```bash
cd dataguard
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./start.sh                 # http://localhost:8000
```

No `.env`, database server, Redis, or LLM key is required. By default DataGuard uses SQLite (`./dataguard.db`) and an in-memory cache/rate limiter. Copy `.env.example` to `.env` to customise anything.

Other launch options:

```bash
./start.sh --reload                        # development auto-reload
PORT=8001 ./start.sh                       # custom port
python app/main.py                         # same app, reads PORT from env/.env
docker build -t dataguard . && docker run -p 8000:8000 -v dataguard-data:/data dataguard
docker compose up --build                  # API + PostgreSQL + Redis
```

Open <http://localhost:8000>, create an account (or click **Try a demo workspace**), and your workspace starts empty. API docs are at `/docs` (Swagger) and `/redoc`.

Health check: `GET /health` returns status/database/cache/environment/version plus cache counters (`cache_hits`, `cache_misses`, `cache_hit_rate_pct`, `cache_avg_hit_latency_ms`, `cache_last_hit_latency_ms`).

---

## How validation works

Each dataset stores an optional rule contract (`RuleConfig`):

| Rule | JSON key | Severity | Failure label |
|---|---|---|---|
| Required columns (schema) | `required_columns` | **Hard** | `SCHEMA(missing: col)` |
| Non-null values (empty/whitespace/`null`/`none` are null) | `non_null_columns` | Soft | `NOT_NULL(col)` |
| Unique values (nulls ignored) | `unique_columns` | **Hard** | `UNIQUE(col)` |
| Regex match on non-empty values (Rust/RE2 syntax, no lookarounds/backreferences) | `regex_rules` | **Hard** | `REGEX(col)` |
| Inclusive numeric range (non-numeric non-empty values fail) | `numeric_ranges` | Soft | `RANGE(col)` |
| At least one data row | always checked | **Hard** | `ROW_COUNT(0)` |

Columns referenced by any rule are automatically added to `required_columns`. **Rules are optional**: an empty contract accepts any non-empty CSV/Parquet file.

Every run evaluates all three checks in the same streaming pass and stores all three outcomes:

| Check | Policy | Result |
|---|---|---|
| **Strict** | Every row must pass; missing columns, empty file, or any failing row blocks. | `PASSED` / `BLOCKED` |
| **Balanced** | Hard failures (schema, unique, regex) block. Soft failures (nulls, ranges) up to **2% of rows** warn; above 2% block. Empty file blocks. | `PASSED` / `WARNED` / `BLOCKED` |
| **Baseline** | Required columns exist and the file has at least one row. | `PASSED` / `BLOCKED` |

The **overall run status follows the Balanced gate**. Strict and Baseline outcomes are reported alongside it in the run record, dashboard cards, run details modal, and Copilot answers.

- Clean file → overall `PASSED`, no alert.
- Soft failures only and ≤ 2% of rows → overall `WARNED`; invalid rows quarantined; a non-blocking `QUALITY_FAIL` alert is created.
- Hard failure, > 2% soft failures, missing columns, or a 0-row/header-only file → overall `BLOCKED`; invalid rows quarantined; a blocking `QUALITY_FAIL` alert is created.
- The 2% check is exact integer math: `soft * 100 > total * 2` blocks; exactly 2% warns.
- Quarantine stores row numbers, raw row values, and `; `-joined failure labels, capped by `MAX_QUARANTINE_ROWS`; `quarantine_truncated` flags when more invalid rows existed than were stored.
- Quarantine rows are captured whenever overall status is `WARNED` or `BLOCKED`.

Uploads accept `.csv`, `.parquet`, and `.json` (JSON is converted to CSV before validation), are streamed to a temporary file in bounded chunks (never read fully into memory), and are removed after the run. Files larger than `MAX_UPLOAD_MB` return `413`; zero-byte uploads and unreadable/invalid files return `422`. Parquet values are cast to strings so every rule behaves identically across formats.

---

## Data sources

When adding a dataset you pick one of three source types. `source_type` is fixed after creation.

### 1. Manual upload (`upload`)
- Validate a file with `POST /api/v1/ingest/{dataset_id}` (JWT, multipart field `file`).
- In the dashboard, drop a file on the dataset Overview (or anywhere on a dataset page).

### 2. Live data API (`api`)
- Configure `source_config.endpoint_url` (required, `http://` or `https://`) and optional `format` (`auto` | `csv` | `parquet` | `json`), `auth_header`, and `auth_token`.
- Trigger a one-off pull with `POST /api/v1/datasets/{dataset_id}/pull` (JWT), or use the dashboard's **Start pull / Stop pull** toggle for continuous streaming.
- DataGuard fetches the URL server-side with httpx (30s timeout, redirects followed, streamed to a bounded temp file) and validates it exactly like an upload. Upstream HTTP errors/network failures return `502`; oversized responses `413`; empty responses `422`.
- **Manual upload:** create a Manual upload dataset (or use the Manual upload card on an empty Overview) and drop a CSV, Parquet, or JSON file into its **Send data** panel. JSON uploads use the same converter as Live API pulls (arrays of objects, wrapped arrays, columnar blocks such as Open-Meteo, nested keys flattened with dots). Upload failures stay visible inline in the panel, and the auto-refresh pauses while a file picker is open or a form field is focused. Drag-and-drop is available on every dataset type (including Live API/S3 datasets, where uploads record manual-upload runs): dropping a file anywhere on a dataset page uploads it to that dataset. The dataset header is a slim details strip (name, badges, source/SLA/last-ingestion/rules in a couple of lines, hidden entirely on the Copilot tab) with no upload button or card box. The Add-dataset wizard's Manual-upload Details step also lets you pick a file up front, which uploads automatically immediately after the dataset is created (choosing a CSV/JSON file in the wizard shows a first-10-rows preview of it before you continue; Parquet previews after upload on the dataset page). Manual-upload datasets have no SLA interval option (uploads happen whenever you send a file), and their Overview previews the first 10 rows of the latest upload.
- **JSON → CSV conversion:** when `format` is `json`, or `auto` detects `application/json` / a `.json` URL / a JSON body (`{` or `[`), the response is converted to CSV before validation. Supported shapes: arrays of objects, a single object (e.g. Binance `/api/v3/ticker/price`), objects wrapping an array such as `{"data": [...]}` / `{"symbols": [...]}` (sibling envelope fields like `status`/`latitude` are broadcast onto every row, never discarded), arrays of arrays (a leading row becomes the header only when every cell is a distinct non-numeric, non-date label — numeric/date first rows stay data), arrays of scalars (`value` column), and **columnar objects of parallel arrays** such as Open-Meteo's `{"hourly": {"time": [...], "temperature_2m": [...]}}` (expanded into one row per index, with sibling values like `current.*`, metadata scalars, and units broadcast across rows; root-level parallel arrays are expanded too). Nested objects are flattened with dot-separated keys (`user.email`, `hourly.temperature_2m`; flattened header collisions are suffixed `a.b`, `a.b_2` so no value is overwritten), nested lists are stored as compact JSON strings, booleans become `true`/`false`, and nulls become empty cells. Invalid JSON returns `502` with a clear detail. The raw download is deleted after conversion; the temp CSV is removed after the run.
- **Live tracking:** every run stores a `LiveSnapshot` with the file's columns and up to 50 sampled rows. `GET /api/v1/datasets/{dataset_id}/live` returns the latest snapshot, the 10 most recent runs, and the dataset's retention policy. The dashboard renders a **Live data tracking** card on API dataset Overviews with an interactive trend chart of the first non-ID numeric column over the Last-15-min stream window (falling back to the snapshot's sampled rows; metric selector when several numeric columns exist, hover crosshair/tooltip with value + capture time, axis gridlines/labels, min/max/change stats), the sampled rows table, recent pulls, and the retention label; the live panels update in place every second and the full dashboard refreshes every second (there are no manual Refresh buttons; ticks pause while typing, a modal/menu is open, or the pointer rests on a control).
- **Full data quality overview:** every run also stores a full-scan column profile (inferred type — boolean/integer/number/string, null count and %, distinct count, numeric min/max, max text length, sample values, and top values with counts for columns with ≤20 distinct values) on the snapshot (`column_profile` in the `/live` response; older snapshots without one are profiled from their sampled rows in the UI). The dashboard's **Data Quality** tab (dataset workspace, plus a summary card on the Overview) shows KPIs (columns, rows scanned, null cells, columns with nulls, missing required columns, valid %), a **Core dimensions** scorecard scoring the latest run across Accuracy (contract-conformance proxy — no external source of truth configured), Completeness (required schema + non-null rates), Consistency (dominant number/boolean/date/text format share per column, stored as `dominant_type_share_pct` in the profile), Validity (regex/range failures, falling back to type conformance), Uniqueness (duplicate rate on unique columns), and Timeliness (freshness against the SLA interval) — each with its definition, score/bar, status pill, and evidence line — plus the schema/values/null-count table with per-column rule tags, the configured quality rules with latest-run failure counts, and the SLA rule (interval, last ingestion, next due, elapsed-against-interval bar, live-stream status, open alerts, retention). Databases created before column profiling are upgraded automatically on startup (additive `column_profile` column, backfilled empty).
- **Retention:** set `source_config.keep_latest_only` (default `false`) to replace previous runs, snapshots, quarantine rows, and alerts on every new ingestion, and/or `source_config.retention_minutes` (default `0` = keep forever) to delete anything older than that window. Both are editable in **Rules & Settings**. Deletion is applied atomically after each ingestion, immediately when settings are saved, and on every SLA heartbeat; snapshot history is also capped at the latest 30 snapshots per dataset.
- **Live streaming (Live data API):** `source_config.stream_enabled` (default `true`) pulls the endpoint continuously every `stream_interval_seconds` (default `1`, range 1–60) and keeps a rolling window of `stream_window_minutes` (default and maximum `15`, tagged **Last 15 min**): e.g. starting at 11:00, one point per changed fetch is stored each second until 11:15 fills the window, then the oldest minute is deleted as each new minute arrives. Only changed payloads are stored (content-hash dedupe, so static endpoints do not write duplicates or quality-alert spam every tick; the latest copy re-enters the window after it expires). Stored points carry their validation run, so the latest point's quality status/schema profile stay accurate, and pruning deletes a point's run/snapshot/quarantine rows with it. Failed fetches back off 15 seconds. `GET /api/v1/datasets/{id}/live/stream` returns the window's points (oldest first, with row order preserved), tag, and latest quality status. The dashboard's **Live streaming** panel (Dataset Overview) shows the tagged window as a live table of the **newest 10 rows** (capture time + first columns, newest highlighted, updated in place every second — no chart), polling the endpoint every second while open. An explicit `stream_enabled=false` is a master stop: no automatic pulling at all. (The `auto_pull_enabled`/`auto_pull_minutes` fields remain accepted and stored for compatibility but no longer drive a minute timer; when the dataset stops, the Live data tracking chart freezes with a slight blur and a “Frozen — data fetch stopped” overlay.) The dashboard controls streaming with a single **Start pull / Stop pull** toggle button (no interval editors in the UI — `stream_interval_seconds`/`stream_window_minutes` remain API-configurable `source_config` fields, defaulting to 1s / Last 15 min). **Stop pull stops everything automatic**: it sets both `stream_enabled=false` and `auto_pull_enabled=false` (and the scheduler re-checks the flag after any in-flight fetch before storing, so a stop lands immediately); **Start pull** resumes per-second streaming with the minute timer off. The legacy minute timer remains available only when configured directly via the API (`stream_enabled=false` + `auto_pull_enabled=true`), and one-off manual pulls remain available via the API. While a dataset is stopped this way, its header badge and the Live streaming / Live data tracking pills turn red and read “Data fetch stopped” (the chart is labeled “Stopped trend”); manual-upload datasets show no streaming/live tags at all. The background scheduler is capped by `LIVE_PULL_TICK_SECONDS` (default 30) when nothing is streaming and can be disabled with `LIVE_STREAM_SCHEDULER_ENABLED=false`. History rolls with the same window: API runs older than the window are deleted automatically (with their points, snapshots, and quarantine rows), and run details (`GET /runs/{id}/data`) show the run's actual stored rows and column profile.
- `auth_token` is stored server-side and never returned by the API. Public responses expose `auth_configured: true/false` and `auth_header` only. On `PATCH`, omitting `auth_token` keeps the stored token; sending `""` clears it.

![S3 trigger panel with token and curl snippet](docs/screenshots/s3-trigger.png)

### 3. S3 trigger (`s3`)
- Configure `bucket` (required), optional `prefix` and `region` for your own reference/display.
- Creating the dataset generates a random `trigger_token` (URL-safe, ~32 chars), returned **only** in the owner-scoped `GET /api/v1/datasets/{dataset_id}` detail and displayed in the dashboard with a copyable `curl` snippet.
- Your pipeline (or an S3 event → Lambda/Function) posts the file:

```bash
curl -X POST "http://localhost:8000/api/v1/triggers/s3/$DATASET_ID" \
  -H "X-Trigger-Token: $TRIGGER_TOKEN" \
  -F "file=@data.csv"
```

- The trigger endpoint is authenticated by `X-Trigger-Token` (constant-time comparison), not JWT. Wrong/missing token → `401`; dataset is not `s3` → `403`; unknown dataset → `404`. It supports `X-Idempotency-Key`, is rate-limited by the dataset owner, and records the run with source `s3`.
- The dashboard Overview and Rules & Settings tabs show the trigger URL, token, curl snippet, and an in-app "Test the trigger with a file" dropzone that calls the same token-authenticated endpoint.

---

## Dashboard guide

The single-page frontend is served from `/` and uses hash routing. No build step or external CDN is required.

### Authentication and empty workspace
- Login / register screen with an optional one-click **Try a demo workspace** button. Passwords are bcrypt-hashed; JWT is stored in `localStorage` (`dataguard.token`, `dataguard.user`).
- A new account starts with **zero datasets, zero runs, zero alerts**. The Overview shows an empty-state hero with **Add dataset**; the sidebar shows "No datasets yet."
- **Demo login:** `POST /api/v1/auth/demo` (no body) creates a brand-new user (`demo-<hex>@demo.dataguard.local`, random unusable password) and returns a JWT just like login. Every click gets its own isolated, empty workspace, so visitors never share or overwrite each other's data. Demo users have `user.is_demo: true`, the sidebar shows a **Demo** badge, and the account expires after `DEMO_LOGIN_TTL_HOURS` (default 24h). Expired demo users are purged on startup and opportunistically on each new demo login (cascading datasets, runs, quarantine rows, and alerts). Creation is rate-limited per client IP by `DEMO_LOGIN_MAX_PER_HOUR` (default 10/h). Set `DEMO_LOGIN_ENABLED=false` to disable the endpoint (`404`) for private deployments.

### Sidebar
- Global navigation: **Overview**, **History**, **Add dataset**. Copilot is dataset-scoped only — there is no workspace-wide Copilot view or sidebar entry; open a dataset and use its **Copilot** tab.
- **Datasets** list (dynamic, with source type, latest status dot, and SLA/blocked badge) linking to each dataset's workspace. Each entry has a **⋮ menu** with **Rename** (inline modal calling `PATCH /datasets/{id}`) and **Delete** (the same confirmation modal as Rules & Settings; deleting the open dataset returns to Overview, deleting another leaves the current view untouched).
- Account email, **Sign out** (no Refresh button anywhere in the UI — the dashboard auto-refreshes every second, pausing while the user interacts). On screens ≤ 1024px the sidebar becomes a slide-in drawer with backdrop and a close button.

![Sidebar dataset three-dot menu with Rename and Delete](docs/screenshots/sidebar-menu.png)

### Global views
- **Overview (workspace monitor):** KPI cards (SLA compliance, datasets, active breaches, unresolved alerts, total runs), per-check performance cards (Strict/Balanced/Baseline latest-run outcomes across datasets), a full-width Datasets table, compact Recent runs, and Open alerts with inline **Resolve**.
- **History:** every run across all sources with filters (dataset, status), pagination (25 per page, **Load more**), and a run details modal showing all three checks, failure breakdown, and links to the dataset/inspector.
- **Add dataset:** three-step wizard — **Source** (Manual upload / Live data API / S3 trigger) → **Details** (name, SLA interval with quick presets, source-specific fields) → **Rules (optional)** (plain-English rule generator plus editable manual builder for required/non-null/unique columns, regex rules, numeric ranges). Review and create.

### Per-dataset workspace (`#/dataset/{id}/...`)
Each dataset has its own slim header (name, source badge, latest status, SLA summary, primary action — Start pull–Stop pull / Trigger setup; manual-upload datasets upload via the dropzone or drag-and-drop) and six tabs:

| Tab | What it shows |
|---|---|
| **Overview** | Dataset monitor: KPIs (total/passed/warned/blocked runs, in quarantine, open alerts), source panel (upload dropzone, Live API pull panel, or S3 trigger panel), **Live streaming** panel for API datasets (rolling Last-15-min window shown as a live newest-10-rows table with capture times; updates in place every second while open), **Live data tracking** card (latest sampled rows, recent pulls, retention label), latest run with all three check cards and failure breakdowns, compact recent runs, and open alerts for this dataset. Live panels update every second in place; the full dashboard also refreshes every second with scroll preserved (ticks pause while typing, a modal or sidebar menu is open, the pointer rests on a control, in settings/chat, or with a file picker open — there are no manual Refresh buttons), and the topbar shows a live clock. |
| **Data Quality** | Core-dimensions scorecard (Accuracy/Completeness/Consistency/Validity/Uniqueness/Timeliness with scores and evidence), full latest-run profile: schema, inferred types, null counts (%) with bars, distinct counts, ranges, sample/top values, missing required columns, the configured quality rules with latest failure counts, and the SLA rule (interval, last ingestion, next due, elapsed bar, live-stream status, retention). |
| **History** | This dataset's runs, filterable by status, paginated with **Load more**; click a row for full run details. |
| **Inspector** | Quarantine rows for this dataset, filterable by run. Each card shows row number, run status/time, pending/replayed state, failure reason chips, raw field values, and actions: **Run details**, **Replay** (marks handled), and copy row JSON. New quarantined rows appear automatically within a second as runs fail, and **Replay all pending** marks every pending row in scope (selected run or all runs) as replayed in one action (`POST /quarantine/{dataset_id}/replay-all`). |
| **Copilot** | Chat scoped to this dataset (the only Copilot entry point — no sidebar or workspace-wide Copilot). All tools and the SLA snapshot are restricted to it, with a separate chat history per dataset. |
| **Rules & Settings** | Rename dataset, change SLA interval, edit the rule contract (same builder/generator as the wizard), edit source configuration (Live API endpoint/auth/format including JSON → CSV, S3 bucket/prefix/region, with trigger token + copy), configure **Data retention** (keep latest pull only, delete data older than N minutes), and a danger zone to **Delete dataset** (confirmation modal; permanently purges every DB row the dataset owns — stream points, snapshots, runs, quarantine rows, and alerts — deleted explicitly children-first rather than by cascade alone, and drops the dataset's in-memory chat history and cached runs in the UI). |

### Interaction details
- Run details modal (from any run row or check card) shows run metadata, all three checks, failure summary, **Open in Inspector**, and **Open dataset**.
- Toasts appear bottom-right for success and for `401` (session expired), `409`, `422`, `429`, `413`, `502`, and other errors. `Escape` closes modals.
- Auto-refresh runs every second (there are no manual Refresh buttons) and pauses when the tab is hidden, a modal or sidebar dataset menu is open, the pointer rests on a control, a form/chat/settings/wizard view is active, or a request is in flight.
- Scroll position resets to top on route and wizard-step changes. Reduced-motion preferences are respected.

---

## API reference

Base URL: `/api/v1`. Authenticated endpoints expect `Authorization: Bearer <JWT>`. Every resource is scoped to the owning user; accessing another user's resource returns `404`.

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `GET` | `/health` (root, not `/api/v1`) | — | Liveness, database and cache status |
| `POST` | `/auth/register` | — | Create account (`email`, `password` ≥ 8 chars, ≤ 72 bytes) → JWT + user |
| `POST` | `/auth/login` | — | Login → JWT + user |
| `POST` | `/auth/demo` | — | Create a fresh, empty, isolated demo workspace → JWT + user (`is_demo: true`); `404` when disabled, `429` when per-IP limit exceeded |
| `POST` | `/datasets/register` | JWT | Create dataset (`name`, `source_type`, `source_config`, `sla_interval_minutes`, `rule_config`) |
| `GET` | `/datasets` | JWT | List datasets with latest run status and check outcomes |
| `GET` | `/datasets/{id}` | JWT | Dataset detail: counts, latest run, health, and `trigger_token` for S3 datasets |
| `GET` | `/datasets/{id}/live` | JWT | Live tracking: latest sampled snapshot, recent pulls, and retention policy |
| `GET` | `/datasets/{id}/live/stream` | JWT | Rolling live-stream window ("Last 15 min" by default): points oldest-first, tag, interval/window, latest quality status |
| `PATCH` | `/datasets/{id}` | JWT | Update `name`, `sla_interval_minutes`, `rule_config`, `source_config` (including retention; unknown fields → `422`) |
| `DELETE` | `/datasets/{id}` | JWT | Permanently delete dataset and every owned row (stream points, snapshots, quarantine, alerts, runs) (`204`) |
| `POST` | `/ingest/{id}` | JWT | Upload CSV/Parquet/JSON (`multipart file`; JSON is converted to CSV) and validate |
| `POST` | `/datasets/{id}/pull` | JWT | Fetch configured Live data API URL (CSV/Parquet/JSON → CSV) and validate |
| `POST` | `/triggers/s3/{id}` | `X-Trigger-Token` | Event-driven S3-trigger ingest (`multipart file`) |
| `GET` | `/runs` | JWT | Run history; query `dataset_id`, `status`, `limit` (1–200), `offset` → `RunPage` |
| `GET` | `/sla/status` | JWT | SLA snapshot (compliance, breaches, alerts, runs, `check_metrics`, per-dataset status); cached 30s with `X-Cache` |
| `GET` | `/quarantine/{dataset_id}` | JWT | Quarantine rows; query `run_id`, `limit` (1–200), `offset` → `QuarantinePage` |
| `POST` | `/quarantine/{row_id}/replay` | JWT | Mark a quarantined row as replayed |
| `GET` | `/alerts` | JWT | Alerts; query `dataset_id`, `resolved` (true/false), `limit` |
| `PATCH` | `/alerts/{id}/resolve` | JWT | Mark an alert resolved |
| `POST` | `/ai/generate-contract` | JWT | Convert plain English into a validated `RuleConfig` |
| `POST` | `/ai/chat` | JWT | Ask the Copilot; optional `dataset_id` scopes tools/snapshot to one dataset |

### Response shapes

- `IngestResult` (returned by ingest/pull/S3 trigger, `201`): run `id`, `dataset_id`, `dataset_name`, `source_type` (actual trigger source), `status` (overall = Balanced), `total_rows`, `valid_rows`, `invalid_rows`, `execution_ms`, `quarantined_rows`, `quarantine_truncated`, `failure_summary`, `checks` (three `CheckOutcome` objects with `key`, `name`, `description`, `status`, `total_rows`, `valid_rows`, `invalid_rows`, `hard_failures`, `soft_failures`, `failure_summary`), `created_at`, `idempotency_key`, `idempotent_replay`.
- `DatasetOut`: `id`, `name`, `source_type`, secret-free `source_config`, `sla_interval_minutes`, `rule_config`, `last_ingested_at`, `is_sla_breached`, `created_at`, `latest_run_status`, `last_run_at`, `latest_checks`.
- `DatasetDetailOut` adds `trigger_token` (S3 only), `latest_run`, `run_count`, `passed_runs`, `warned_runs`, `blocked_runs`, `quarantine_count`, `open_alert_count`, `healthy`, `breached`.
- `SLAStatusOut`: `compliance_pct`, `total_datasets`, `compliant_datasets`, `active_breaches`, `unresolved_alerts`, `total_runs`, `blocked_runs`, `check_metrics` (`strict`/`balanced`/`baseline` with `passed`, `warned`, `blocked`, `no_runs`), `datasets`, `generated_at`, `cache_ttl_seconds`.
- Errors use `{"detail": "message"}`. `422` also includes an `errors` array of `{loc, msg, type}`.

### Headers and status codes

- `X-Idempotency-Key` on ingest/pull/S3 trigger (max 128 chars, no control characters): a repeated key for the same user+dataset returns the stored original run with `X-Idempotency-Replayed: true` and does not create a second run or alert. Keys are namespaced and hashed in storage; replay survives cache expiry via the database.
- Rate limiting applies per user to ingest, pull, and S3 trigger (default 60 requests / 60 seconds, configurable). Responses include `X-RateLimit-Remaining`; `429` includes `Retry-After`.
- Demo login is rate-limited per client IP (`DEMO_LOGIN_MAX_PER_HOUR`, default 10/hour) and returns `X-Demo-Workspace: true`, `X-Demo-TTL-Hours`, and `X-RateLimit-Remaining` on success; `404` when `DEMO_LOGIN_ENABLED=false`.
- Common errors: `401` bad credentials/expired JWT/invalid trigger token, `403` non-S3 dataset on trigger, `404` not found or not owned, `409` duplicate dataset name or email, `413` file too large, `422` schema/rule/upload/validation errors, `429` rate limit, `502` upstream API fetch failure.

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

# 5. Mark a quarantined row as replayed
curl -s -X POST "$BASE/quarantine/$ROW_ID/replay" -H "$AUTH" | python -m json.tool

# 6. Update settings/rules (source_type is immutable; omitted auth_token is kept)
curl -s -X PATCH "$BASE/datasets/$DATASET_ID" -H "$AUTH" \
  -H "Content-Type: application/json" \
  -d '{"name":"orders_v2","sla_interval_minutes":30,"rule_config":{}}'

# 7. Live data API dataset and pull
API_ID=$(curl -s -X POST "$BASE/datasets/register" -H "$AUTH" \
  -H "Content-Type: application/json" -d '{
    "name": "live_orders", "source_type": "api", "sla_interval_minutes": 15,
    "source_config": {"endpoint_url": "https://example.com/feed.csv", "format": "auto",
                      "auth_header": "X-API-Key", "auth_token": "secret"}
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

## AI Copilot and rule generator

Copilot chat is **AI-only**: it answers through the user's BYOK key or the deployment env key (`LLM_API_KEY`/`LLM_BASE_URL`/`LLM_MODEL`), and replies that AI is not configured when neither exists — it never falls back to a local engine. The plain-English rule generator uses the same key resolution but keeps a deterministic local parser as fallback, so it works with no key at all. Responses report their source (`"llm"`, `"rules"` for the generator fallback, or `"unavailable"` for unconfigured chat).

### Rule generator — `POST /api/v1/ai/generate-contract`
- Input: `{"description": "Required columns id, email, age. Email must be valid and not null. Age between 0 and 120. id must be unique."}`
- Output: `{"rule_config": {...}, "source": "rules"|"llm", "explanation": "..."}`.
- Generated rules are validated against the same `RuleConfig` schema (RE2-compatible regexes, finite ranges, referenced columns auto-required). Unparseable descriptions return `422`.
- The dashboard's wizard and Rules & Settings tab expose this as **Describe rules in plain English → Generate rules**, followed by an editable manual builder.

### Copilot — `POST /api/v1/ai/chat`
- Input: `{"message": "...", "dataset_id": "optional-uuid"}`. Output: `{"answer": "...", "tools_used": [{name, arguments, summary}], "source": "llm"}` (`"unavailable"` with an explanatory answer when no AI key is configured).
- When `dataset_id` is provided, ownership is verified first and **every tool and the SLA snapshot are restricted to that dataset**. The dashboard only exposes Copilot inside a dataset (its Copilot tab) and keeps a separate chat history per dataset.
- Validated, read-only tools (only these names are accepted):

| Tool | Returns |
|---|---|
| `get_dataset_sla_stats` | SLA compliance, breaches, unresolved alerts, per-check metrics, per-dataset freshness/latest status |
| `get_recent_failed_runs` | Recent WARNED/BLOCKED runs with failure summaries and all-three-check verdicts |
| `get_quarantine_samples` | Recent quarantined rows with row number, failure reason, and raw values |
| `get_column_profile` | Latest schema per dataset: column names, inferred types, null counts/percentages (worst columns first), distinct counts, ranges, and sample/top values |

![Copilot chat with a connected AI model](docs/screenshots/copilot.png)

- **BYOK (bring your own key):** in the Copilot **AI settings** dialog (or `GET/PUT/DELETE /ai/byok`, `POST /ai/byok/test`) each user can store their own provider key — OpenAI, Google Gemini, Claude (Anthropic, native Messages API), Groq, NVIDIA, or DeepSeek — with an official-model picker and a provider-automatic base URL (no manual endpoint entry in the UI; `base_url` remains API-configurable for proxies). An API key is required to save BYOK settings (422 without one, unless a key is already stored). Keys are Fernet-encrypted at rest with a key derived from `JWT_SECRET`, scoped to the user, never returned by the API (only a masked last-4 hint), and only sent to the chosen provider. The key is saved **once per user** and then powers every dataset's Copilot chat and the plain-English rule generator project-wide — no per-chat setup. Once configured, the Copilot title, status pill, and per-message attribution show the registry AI name directly (provider label · model, e.g. “Groq · openai/gpt-oss-120b”) instead of a generic “DataGuard AI”/“LLM”. Resolution order: the user's BYOK settings, then the deployment env key (`LLM_*`), then Copilot chat is unavailable (AI-only — it never falls back to a local rules engine). **Test connection** probes the provider/model/key with one tiny request and reports latency or the upstream error.
- **Copilot chat is AI-only:** without a BYOK or server key it replies that AI is not configured (pointing to AI settings) instead of answering locally, and provider failures surface as an unavailable message rather than a rules-engine answer. (The plain-English rule generator in the wizard/settings still falls back to its deterministic parser when no key is configured.)

---

## SLA heartbeat and alerts

- Each dataset has `sla_interval_minutes` (1 – 525,600). `last_ingested_at` updates on every successful ingest/pull/trigger (any run, including BLOCKED).
- A background task runs every `SLA_HEARTBEAT_SECONDS` (default 60s). If a dataset's last ingestion is older than its interval, it atomically transitions `is_sla_breached` from `false` to `true` and creates one `FRESHNESS_BREACH` alert. The conditional update prevents duplicate alerts across concurrent workers. Each heartbeat also sweeps every dataset's retention policy (time-based deletions, keep-latest-only cleanup, and snapshot history cap).
- A dataset is shown as breached (`healthy: false`) if `is_sla_breached` is true **or** its latest run overall status is `BLOCKED`. SLA compliance = non-breached datasets / total datasets (100% when empty).
- Every ingest/pull/trigger resets `is_sla_breached = false` and auto-resolves any open `FRESHNESS_BREACH` alert for that dataset, but leaves `QUALITY_FAIL` alerts open until resolved manually.
- `QUALITY_FAIL` alerts are created for overall `WARNED` and `BLOCKED` runs; the message includes invalid/total row counts, top failure labels (or missing columns), and all three check verdicts.
- If `WEBHOOK_URL` is set, each freshness breach also POSTs a Slack/Discord-compatible JSON payload (`text`, `content`, `dataset`, `source_type`).
- `GET /api/v1/sla/status` is cached per user for `SLA_CACHE_TTL_SECONDS` (default 30s, header `X-Cache: HIT|MISS`). Ingestion, dataset changes, and alert resolution invalidate the user's cached snapshot.

---

## Security, isolation, and limits

- **Auth:** email/password registration and login, bcrypt password hashing (passwords > 72 bytes rejected), HS256 JWT (`JWT_EXPIRE_MINUTES`, default 12h). No refresh tokens or password reset endpoints.
- **Demo workspaces:** each `POST /auth/demo` creates a unique user with a random, never-exposed password and an empty workspace; there are no shared demo credentials and no seeded data. Demo accounts are identified by the `@demo.dataguard.local` email domain, rate-limited per IP, and deleted (with all owned data) after `DEMO_LOGIN_TTL_HOURS`.
- **Isolation:** every dataset, run, quarantine row, alert, SLA snapshot, Copilot tool call, and S3 trigger is scoped to its owner. Cross-user IDs return `404`. Dataset names are unique per owner (`409` on duplicates).
- **Secrets:** Live API `auth_token` is never returned in any response (only `auth_configured` + `auth_header`). S3 `trigger_token` is returned only in the owner's `GET /datasets/{id}` detail. Passwords and JWT secrets are never logged.
- **Trigger auth:** `X-Trigger-Token` compared with `secrets.compare_digest`; tokens are generated with `secrets.token_urlsafe(24)`.
- **Outbound requests:** Live API pulls fetch the configured `http(s)` URL server-side and follow redirects. There is no private-IP allow/deny list; in shared or multi-tenant deployments restrict egress (or only expose this feature to trusted users).
- **Uploads:** suffix allow-list (`.csv`, `.parquet`, `.json`), streamed copy with `MAX_UPLOAD_MB` bound, lazy Polars scan with streaming engine, quarantine materialisation capped at `MAX_QUARANTINE_ROWS`.
- **Rate limiting / cache:** in-memory by default (per-process); set `REDIS_URL` for shared sliding-window rate limits, idempotency cache, and SLA cache across instances. The app degrades to memory fallback if Redis is unreachable. `GET /health` reports cache counters (`cache_hits`, `cache_misses`, `cache_hit_rate_pct`, `cache_avg_hit_latency_ms`, `cache_last_hit_latency_ms`); the dashboard sidebar footer shows them generically as “Cache hit latency … · % hits” (tooltip: average/last hit latency and hit/miss counts) without naming the backing store.
- **CORS:** same-origin by default (the bundled UI uses relative URLs). Set `CORS_ORIGINS` to allow other origins.
- **Schema management:** tables are created with SQLAlchemy `create_all` on startup. There is no migration tool; schema changes require a fresh database or manual migration.

---

## Configuration

All settings are environment variables (or `.env`); every one has a working default.

| Variable | Default | Notes |
|---|---|---|
| `ENVIRONMENT` | `local` | `local`/`dev` or deployment name (`docker`, `production`) |
| `DEBUG` | `false` | Enables reload when launching `app/main.py` |
| `DATABASE_URL` | `sqlite+aiosqlite:///./dataguard.db` | `postgres://` and `postgresql://` are normalised to asyncpg; SQLite paths to aiosqlite |
| `REDIS_URL` | empty | Empty → in-memory cache/rate limiter/idempotency |
| `PORT` | `8000` | Server port |
| `JWT_SECRET` | dev placeholder | **Change for any shared deployment** |
| `JWT_ALGORITHM` / `JWT_EXPIRE_MINUTES` | `HS256` / `720` | Token signing |
| `CORS_ORIGINS` | empty | Comma-separated origins; empty = same-origin only |
| `SLA_HEARTBEAT_SECONDS` | `60` | Freshness check interval |
| `SLA_CACHE_TTL_SECONDS` | `30` | SLA snapshot cache TTL |
| `RATE_LIMIT_MAX_REQUESTS` / `RATE_LIMIT_WINDOW_SECONDS` | `60` / `60` | Per-user ingest/pull/trigger limit |
| `IDEMPOTENCY_TTL_SECONDS` | `86400` | Cache TTL for replay payloads (DB replay still works after) |
| `MAX_UPLOAD_MB` | `100` | Upload and API-pull size limit |
| `MAX_QUARANTINE_ROWS` | `10000` | Rows stored per run; `quarantine_truncated` flags overflow |
| `DEMO_LOGIN_ENABLED` | `true` | Enables one-click `POST /auth/demo` and the auth-screen demo button; `false` → endpoint `404` |
| `DEMO_LOGIN_TTL_HOURS` | `24` | Demo workspaces older than this are purged on startup and on new demo logins |
| `DEMO_LOGIN_MAX_PER_HOUR` | `10` | Per-client-IP demo workspace creation limit per hour |
| `LLM_API_KEY` / `LLM_BASE_URL` / `LLM_MODEL` | empty / Groq / `openai/gpt-oss-120b` | Optional server-level LLM key (per-user BYOK overrides it); empty = Copilot unavailable, rule generator falls back locally |
| `WEBHOOK_URL` | empty | Optional Slack/Discord-compatible freshness-breach webhook |

Docker note: the image defaults to `sqlite+aiosqlite:////data/dataguard.db` with a `/data` volume and runs as non-root user `dataguard`. `docker-compose.yml` wires PostgreSQL 16 and Redis 7. For Render/Railway, point `DATABASE_URL` at the provided Postgres URL, set a strong `JWT_SECRET`, and optionally `REDIS_URL`/`LLM_API_KEY`/`WEBHOOK_URL`.

---

## Project structure

```text
dataguard/
├── app/
│   ├── main.py                  # FastAPI app, error handlers, /health, SLA worker, static frontend
│   ├── api/v1/routes.py         # All /api/v1 endpoints (auth, datasets, ingest, triggers, runs, SLA, quarantine, alerts, AI)
│   ├── core/
│   │   ├── config.py            # Pydantic settings + URL normalisation
│   │   ├── database.py          # Async engine/session, SQLite/Postgres portability
│   │   ├── cache.py             # Memory/Redis cache, rate limiter, idempotency store
│   │   └── security.py          # bcrypt hashing + JWT
│   ├── models/db.py             # User, Dataset, IngestionRun, LiveSnapshot, QuarantineRow, SlaAlert
│   ├── schemas/contracts.py     # Pydantic request/response contracts
│   └── services/
│       ├── validator.py         # Streaming Polars engine + Strict/Balanced/Baseline checks + live sample
│       ├── ingestion.py         # Persist runs/snapshots/quarantine/alerts, retention, idempotent replay lookup
│       ├── sources.py           # Bounded httpx fetch + JSON→CSV conversion for Live data API pulls
│       ├── sla.py               # SLA snapshot + per-check metrics
│       ├── sla_worker.py        # State-tracked freshness heartbeat + retention sweep + webhook
│       ├── demo.py              # Ephemeral demo workspaces: create + purge expired
│       └── ai_agent.py          # Rule generator + Copilot (LLM tool-calling + deterministic fallback)
├── frontend/
│   ├── index.html               # Auth screen + app shell (sidebar, topbar, main, modal root, toasts)
│   ├── styles.css               # Dark theme, components, responsive breakpoints
│   └── app.js                   # ES6 state, hash router, views, wizard, inspector, chat, API client
├── scripts/benchmark.py         # Polars validation benchmark (no server needed)
├── tests/
│   ├── conftest.py              # Temp SQLite DB, test client, fixtures
│   ├── test_api.py              # Core auth/validation/idempotency/SLA/AI tests
│   └── test_sources_history.py  # API/S3 sources, PATCH/DELETE, history, detail, scoped Copilot
├── Dockerfile / docker-compose.yml
├── .env.example
├── requirements.txt
├── ruff.toml / pytest.ini
└── start.sh
```

---

## Tests and benchmark

```bash
ruff check .
python -m pytest -q
python scripts/benchmark.py --rows 1000            # quick smoke
python scripts/benchmark.py --rows 250000          # full benchmark
```

The test suite (55 tests) runs against a temporary SQLite database with the LLM disabled, a high rate limit, and a long heartbeat interval. Coverage includes:

- Health, register/login, duplicate email, unauthorized access, password hashing, empty-workspace guarantee (demo route gone).
- Demo login: isolated empty workspaces per click, `is_demo` flag and headers, per-IP rate limiting (`429`), disabled mode (`404`), and TTL purge with cascade while regular accounts are kept.
- All-three-check results on every run, Strict/Balanced/Baseline verdicts, missing required columns, exact 2% soft-failure tolerance (`WARNED`), >2% (`BLOCKED`), hard failures, clean runs, optional rules, empty/header-only files, Parquet parity.
- Idempotent replay (no double counting/alerts), upload and contract validation errors, strict cross-user isolation across every resource.
- SLA cache HIT/MISS, alert resolution, state-tracked deduplicated freshness breaches, ingest rate limiting (`429` + `Retry-After`).
- Rule generator fallback and Copilot tool validation/root-cause explanation.
- Live API config validation + secret masking, S3 trigger token auth + ingest, API pull success/auth failure/error mapping, JSON→CSV conversion (single object, nested arrays, wrapped arrays, array-of-arrays, columnar parallel arrays such as Open-Meteo, invalid JSON, lossless wrapper-sibling broadcast, flattened-collision suffixing, numeric/data-row header guard), JSON manual uploads, live tracking snapshots + isolation, full-scan column profiles (upload + API pull), streaming master-stop semantics + stream-cycle failure backoff, live-stream cycle (store/dedupe/rolling-window prune) + stream endpoint, keep-latest-only replacement + time-based retention sweep, `PATCH` settings/rules/secrets, S3 `PATCH` + permanent-purge `DELETE`, run history filters/pagination/ordering, dataset detail counts/filters and dataset-scoped Copilot.

Benchmark example (250,000 rows, 11 MB, 0.5% soft-invalid, this machine — numbers vary by hardware):

| Overall | Strict | Balanced | Baseline | Rows | Valid | Invalid | Quarantined | Engine ms | Wall ms | Rows/s | Process RSS |
|---|---|---|---|---|---|---|---|---|---|---|---|
| WARNED | BLOCKED | WARNED | PASSED | 250,000 | 248,750 | 1,250 | 1,250 | 335.0 | 335.4 | 745,373 | 215.3 MB |

`scripts/benchmark.py` accepts `--rows`, `--invalid-pct`, and `--keep PATH` to write the generated CSV. It evaluates all three checks in one pass and needs no server or database.

---

## Design notes

- **Why all three checks?** Evaluating Strict, Balanced, and Baseline in the same pass costs no extra scan while showing what each policy would have decided. Overall status follows Balanced so teams get a sensible default: hard integrity failures always block, small amounts of soft noise warn, and clean data passes.
- **Balanced threshold:** soft failures are null (`NOT_NULL`) and range (`RANGE`) failures; hard failures are schema, uniqueness, and regex. At most 2% soft-failing rows → `WARNED`; more → `BLOCKED`. Strict blocks on any invalid row.
- **Empty/header-only files:** blocked by all three checks (`ROW_COUNT(0)`), because a zero-row batch is treated as a pipeline failure.
- **Quarantine on WARNED:** warned runs still isolate their invalid rows so they can be inspected or replayed after correction.
- **Replay semantics:** `POST /quarantine/{row_id}/replay` is a handled marker for operators; it does not re-ingest data. Re-send a corrected file to create a new run.
- **Idempotency scope:** client keys are scoped by user + dataset and hashed, so the same key can be reused safely across datasets/users.
- **AI-only chat, local-first generator:** Copilot never answers without a configured AI key (BYOK or env) — no invented local answers. The rule generator deliberately keeps its deterministic parser fallback so plain-English rules work offline and without a key.
- **S3 trigger design:** this project does not call AWS APIs or poll buckets; an external pipeline (e.g., S3 event notification → Lambda) posts the object to the token-authenticated trigger endpoint. Bucket/prefix/region are stored for reference and display.

---

## License

MIT — see [LICENSE](LICENSE). Copyright © 2026 trinay126.
