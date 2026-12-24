<div align="center">

# DataGuard

**Data quality, quarantine, and freshness monitoring for live data pipelines.**

Validate uploads, HTTP feeds, and S3 events in one Polars pass. Quarantine bad rows, track freshness, and ask a dataset-scoped Copilot what went wrong.

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.141-009688?style=flat-square&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Polars](https://img.shields.io/badge/Polars-2.1-CD792C?style=flat-square&logo=polars&logoColor=white)](https://pola.rs/)
[![SQLAlchemy](https://img.shields.io/badge/SQLAlchemy-2.0-D71F00?style=flat-square&logo=sqlalchemy&logoColor=white)](https://www.sqlalchemy.org/)
[![Tests](https://img.shields.io/badge/tests-55%20passing-brightgreen?style=flat-square)](#testing)
[![License](https://img.shields.io/badge/license-MIT-blue?style=flat-square)](LICENSE)

<sub>FastAPI · Polars · SQLAlchemy 2 · SQLite / PostgreSQL · Optional Redis · Vanilla JS SPA</sub>

[**Features**](#features) · [**Screenshots**](#screenshots) · [**Architecture**](#architecture) · [**Run locally**](#run-locally)

<!--
Live demo buttons — uncomment and replace YOUR-URL once deployed:

[![Live Demo](https://img.shields.io/badge/Live_Demo-Open-2ea44f?style=for-the-badge&logo=googlechrome&logoColor=white)](https://YOUR-URL)
[![API Docs](https://img.shields.io/badge/API_Docs-Swagger-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://YOUR-URL/docs)
-->

</div>

<img src="docs/assets/hero.png" alt="DataGuard hero — Catch bad data before it spreads. A live dashboard preview with Strict, Balanced, and Baseline verdicts." width="100%">

## Features

<table>
<tr>
<td width="50%" valign="top">
<img src="docs/assets/icons/validation.svg" width="46" alt=""><br>
<h3>Three checks, one pass</h3>
<p>Every file is evaluated against <strong>Strict</strong>, <strong>Balanced</strong>, and <strong>Baseline</strong> policies in the same Polars scan. Overall status follows Balanced: hard failures or more than 2% soft failures block, soft failures within 2% warn, and clean batches pass.</p>
</td>
<td width="50%" valign="top">
<img src="docs/assets/icons/quarantine.svg" width="46" alt=""><br>
<h3>Quarantine with context</h3>
<p>Invalid rows are stored with their row number, raw values, and exact failure labels. Filter by run, inspect the evidence, and mark rows as replayed when handled.</p>
</td>
</tr>
<tr>
<td width="50%" valign="top">
<img src="docs/assets/icons/live.svg" width="46" alt=""><br>
<h3>Live HTTP feeds</h3>
<p>API datasets pull every second by default into a rolling 15-minute window. Unchanged payloads are skipped by content hash, and expired points remove their linked runs and snapshots.</p>
</td>
<td width="50%" valign="top">
<img src="docs/assets/icons/s3.svg" width="46" alt=""><br>
<h3>S3 event triggers</h3>
<p>Connect a bucket notification and Lambda to a token-authenticated trigger endpoint. DataGuard needs no AWS credentials and never polls your bucket.</p>
</td>
</tr>
<tr>
<td width="50%" valign="top">
<img src="docs/assets/icons/sla.svg" width="46" alt=""><br>
<h3>SLA heartbeat and alerts</h3>
<p>A background heartbeat checks freshness every minute, raises one deduplicated <code>FRESHNESS_BREACH</code> alert per outage, records quality alerts, and sends optional Slack or Discord webhooks.</p>
</td>
<td width="50%" valign="top">
<img src="docs/assets/icons/copilot.svg" width="46" alt=""><br>
<h3>Dataset-scoped Copilot</h3>
<p>Debug failures with your own OpenAI, Gemini, Claude, Groq, NVIDIA, or DeepSeek key. Tools are read-only and scoped to one dataset; keys are encrypted at rest and never logged.</p>
</td>
</tr>
</table>

- **Data Quality profiles:** six-dimension scorecard plus column types, null counts, distinct counts, ranges, samples, and top values.
- **Live tracking chart:** visualizes the selected numeric column over the live window; the metric dropdown updates immediately and survives live refresh.
- **Plain-English rules:** generate validated rule contracts through an LLM or the deterministic offline parser.
- **Three themes and persistent demos:** Midnight, Daylight, and Ember themes; per-device demo workspaces keep their data for 24 hours by default.

## Screenshots

<table>
<tr>
<td width="50%" valign="top">
<img src="docs/assets/shot-chart.png" alt="Live tracking chart frozen after Stop pull" width="100%">
<p align="center"><sub><strong>Live tracking</strong> — Stop pull freezes the chart immediately and keeps the latest snapshot, recent pulls, and retention settings visible.</sub></p>
</td>
<td width="50%" valign="top">
<img src="docs/assets/shot-s3.png" alt="S3 trigger panel with token, URL, and curl command" width="100%">
<p align="center"><sub><strong>S3 trigger</strong> — Connect an event pipeline with a token-authenticated URL and a ready-to-copy curl command.</sub></p>
</td>
</tr>
<tr>
<td width="50%" valign="top">
<img src="docs/assets/shot-copilot.png" alt="Dataset-scoped Copilot chat" width="100%">
<p align="center"><sub><strong>Dataset Copilot</strong> — Ask about failures and SLA status through read-only tools scoped to the open dataset.</sub></p>
</td>
<td width="50%" valign="top">
<img src="docs/assets/shot-sidebar.png" alt="Sidebar dataset menu with Rename and Delete actions" width="100%">
<p align="center"><sub><strong>Workspace control</strong> — Manage datasets from the sidebar; deleting one removes its runs, quarantine rows, and alerts.</sub></p>
</td>
</tr>
</table>

## Architecture

<img src="docs/assets/architecture.png" alt="Architecture diagram: uploads, HTTP APIs, and S3 events through Lambda enter FastAPI, pass through one Polars validation scan, and persist runs, profiles, quarantine rows, and alerts to SQLite or PostgreSQL for the dashboard and Copilot." width="100%">

The request path is **authenticate → rate limit → ownership check → idempotency replay check → stream to a temp file → validate → persist**.

- **One shared state layer:** SQLite or PostgreSQL for durable data; in-memory cache, rate limiting, and idempotency by default, or Redis when `REDIS_URL` is set. If Redis becomes unreachable, the app falls back to memory.
- **In-process background work:** the live scheduler and SLA heartbeat run inside the FastAPI lifespan, so keep one app worker or instance.
- **Owner-scoped everywhere:** datasets, runs, quarantine rows, alerts, live snapshots, and Copilot tools are isolated per user; cross-user IDs return `404`.
- **Secrets stay masked:** upstream API tokens are never returned, S3 trigger tokens appear only in the owner's dataset detail, and BYOK keys are encrypted with a key derived from `JWT_SECRET`.

## Validation

Each dataset has an optional rule contract. An empty contract accepts any non-empty supported file, and every column referenced by a rule is automatically required.

| Rule | JSON key | Severity | Failure label |
|---|---|:---:|---|
| Required columns | `required_columns` | Hard | `SCHEMA(missing: col)` |
| Non-null values (empty, whitespace, `null`, `none` count as null) | `non_null_columns` | Soft | `NOT_NULL(col)` |
| Unique values (nulls ignored) | `unique_columns` | Hard | `UNIQUE(col)` |
| Regex on non-empty values | `regex_rules` | Hard | `REGEX(col)` |
| Inclusive numeric range on non-empty values | `numeric_ranges` | Soft | `RANGE(col)` |
| At least one data row | always checked | Hard | `ROW_COUNT(0)` |

| Policy | Passes when | Outcome |
|---|---|---|
| **Strict** | Every row passes and required columns exist | `PASSED` / `BLOCKED` |
| **Balanced** | No hard failures, soft failures are at most 2% of rows, and the file is non-empty | `PASSED` / `WARNED` / `BLOCKED` |
| **Baseline** | Required columns exist and the file has at least one row | `PASSED` / `BLOCKED` |

Overall status follows **Balanced**. Above 2% soft failures blocks; exactly 2% warns. Zero-row and header-only files are blocked by every check. Invalid rows are quarantined for `WARNED` and `BLOCKED` runs, capped by `MAX_QUARANTINE_ROWS` with `quarantine_truncated` set when the cap is exceeded.

Supported formats are `.csv`, `.parquet`, and `.json`. JSON uploads and API responses are converted to CSV before validation, and uploads or API responses are streamed to a temporary file rather than loaded into memory at once. Regexes must be RE2-compatible (no lookarounds or backreferences). Marking a quarantined row as **replayed** records that it was handled; it does not re-ingest the row.

The **Data Quality** tab scores the latest run across Accuracy, Completeness, Consistency, Validity, Uniqueness, and Timeliness, alongside per-column types, null counts, distinct counts, min/max, samples, and top values.

## Data sources

| Source | How it arrives | Auth |
|---|---|---|
| **Upload** | Dashboard dropzone or `POST /api/v1/ingest/{dataset_id}` | JWT |
| **Live data API** | One-off pull or background streaming via `POST /api/v1/datasets/{dataset_id}/pull` | JWT |
| **S3 trigger** | Your S3 event pipeline or Lambda posts the object as multipart `file` | `X-Trigger-Token` |

Live API datasets accept CSV, Parquet, or JSON responses and support optional upstream `auth_header` / `auth_token` values (tokens are never returned by the API). Streaming keeps a rolling 1–15 minute window (default 15), skips unchanged payloads using a SHA-256 content hash, backs off for 15 seconds after failed fetches, and stops immediately on **Stop pull**; **Start pull** resumes and wakes the scheduler. `stream_enabled=false` disables automatic pulling, `keep_latest_only` replaces previous runs, snapshots, quarantine rows, and alerts on each ingest, and `retention_minutes` deletes older data (`0` keeps history forever).

JSON conversion handles arrays of objects, single objects, wrapped arrays, arrays of arrays, and columnar parallel arrays. Nested objects are flattened with dot keys, and naming collisions get `_2`, `_3`, suffixes instead of overwriting values.

S3 trigger tokens are generated per dataset and returned only in the owner-scoped dataset detail response. Wrong or missing tokens return `401`; using the endpoint for a non-S3 dataset returns `403`.

```bash
curl -X POST "http://localhost:8000/api/v1/triggers/s3/$DATASET_ID" \
  -H "X-Trigger-Token: $TRIGGER_TOKEN" \
  -F "file=@data.csv"
```

## SLA, alerts, and Copilot

### Freshness and alerts

- Each dataset has an SLA interval from 1 minute to one year. Every ingest updates `last_ingested_at`, including runs whose status is `BLOCKED`.
- A background heartbeat runs every `SLA_HEARTBEAT_SECONDS` (default 60s). A missed interval raises one `FRESHNESS_BREACH` alert per outage. New data clears the breach and auto-resolves open freshness alerts, while `QUALITY_FAIL` alerts remain open until resolved manually.
- A dataset is unhealthy when it is freshness-breached or its latest run is `BLOCKED`. `WEBHOOK_URL` sends Slack/Discord-compatible JSON payloads on freshness breaches, and `GET /api/v1/sla/status` is cached per user with `X-Cache: HIT|MISS`.
- Keep one app process: the heartbeat and live scheduler run inside the FastAPI lifespan.

### Copilot and rule generation

- `POST /api/v1/ai/generate-contract` turns plain English into a validated `RuleConfig`. It uses BYOK or server `LLM_*` settings when available and falls back to a deterministic local parser so rules can still be generated offline.
- `POST /api/v1/ai/chat` answers through the user's BYOK provider or server key. Without either, it reports that AI is not configured instead of inventing an answer. When `dataset_id` is supplied, ownership is checked and every tool call is restricted to that dataset.
- The four read-only tools are `get_dataset_sla_stats`, `get_recent_failed_runs`, `get_quarantine_samples`, and `get_column_profile`.
- Supported BYOK providers: OpenAI, Google Gemini, Claude (Anthropic), Groq, NVIDIA, and DeepSeek. Keys are Fernet-encrypted at rest with a key derived from `JWT_SECRET`, masked in responses, and never logged. Resolution order: user BYOK key → server `LLM_API_KEY` → unavailable.

### Dashboard and demo workspaces

- The frontend is a no-build single-page app served from `/`, with hash routing and no CDN. The active view refreshes every second, pauses while a form, modal, file picker, or chat is in use, and preserves scroll position during live panel updates.
- Global views are Overview, History, and Add dataset. Dataset tabs are Overview, Data Quality, History, Inspector, Copilot, and Rules & Settings.
- Midnight, Daylight, and Ember themes are available; the selected theme is applied before first paint to avoid flashing.
- Demo workspaces map a persistent per-device ID to an isolated 24-hour workspace. New workspaces start empty, returning visits recover saved data, and new demo creation is rate-limited per IP. Set `DEMO_LOGIN_ENABLED=false` to disable.
- Deleting a dataset permanently removes the dataset and its runs, snapshots, stream points, quarantine rows, and alerts.

## Run locally

<details>
<summary><strong>Quick start, Docker, configuration, API, and deployment notes</strong></summary>
<br>

### Quick start

Requires Python 3.11+.

```bash
git clone https://github.com/trinay126/DataGuard.git
cd DataGuard
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./start.sh
```

Open [http://localhost:8000](http://localhost:8000) and click **Try a demo workspace**, or register a new account. SQLite and an in-memory cache are used by default, so no `.env` file or database server is required. Copy `.env.example` to `.env` when you want to change defaults.

| Option | Command |
|---|---|
| Auto-reload during development | `./start.sh --reload` |
| Custom port | `PORT=8001 ./start.sh` |
| Docker with persistent SQLite volume | `docker build -t dataguard . && docker run --rm -p 8000:8000 -v dataguard-data:/data dataguard` |
| API + PostgreSQL 16 + Redis 7 | `docker compose up --build` |

Useful URLs: dashboard `/`, Swagger UI `/docs`, ReDoc `/redoc`, health check `/health`.

### Configuration

Every setting has a working default; the full list lives in [`.env.example`](.env.example).

| Variable | Default | Notes |
|---|---|---|
| `ENVIRONMENT` | `local` | Deployment label, e.g. `production` |
| `DATABASE_URL` | `sqlite+aiosqlite:///./dataguard.db` | `postgres://` and `postgresql://` are converted to `postgresql+asyncpg://` automatically |
| `REDIS_URL` | empty | Empty uses in-memory cache, rate limiter, and idempotency store |
| `JWT_SECRET` | dev placeholder | Change for any shared deployment; also derives BYOK encryption |
| `SLA_HEARTBEAT_SECONDS` | `60` | Freshness and retention sweep interval |
| `MAX_UPLOAD_MB` / `MAX_QUARANTINE_ROWS` | `100` / `10000` | Size limit per upload/API response; quarantine rows stored per run |
| `DEMO_LOGIN_ENABLED` | `true` | Enables `POST /auth/demo`; `false` returns `404` |
| `LLM_API_KEY` | empty | Optional server-side Copilot key; set `LLM_BASE_URL` and `LLM_MODEL` to match your provider |
| `WEBHOOK_URL` | empty | Optional Slack/Discord-compatible freshness webhook |

### API at a glance

All routes are under `/api/v1` except `/health`. Authenticated routes expect `Authorization: Bearer <JWT>`. Full request and response schemas are available at `/docs`.

| Area | Endpoints |
|---|---|
| Auth | `POST /auth/register`, `POST /auth/login`, `POST /auth/demo` |
| Datasets | `POST /datasets/register`, `GET /datasets`, `GET /datasets/{id}`, `PATCH /datasets/{id}`, `DELETE /datasets/{id}` |
| Ingestion | `POST /ingest/{id}`, `POST /datasets/{id}/pull`, `POST /triggers/s3/{id}` |
| Live data | `GET /datasets/{id}/live`, `GET /datasets/{id}/live/stream` |
| Runs and quality | `GET /runs`, `GET /runs/{run_id}/data`, `GET /sla/status` |
| Quarantine and alerts | `GET /quarantine/{dataset_id}`, `POST /quarantine/{row_id}/replay`, `POST /quarantine/{dataset_id}/replay-all`, `GET /alerts`, `PATCH /alerts/{alert_id}/resolve` |
| AI | `POST /ai/generate-contract`, `POST /ai/chat`, `GET/PUT/DELETE /ai/byok`, `POST /ai/byok/test` |

- Ingest, pull, and S3 trigger accept `X-Idempotency-Key` (max 128 characters). Repeating the same key for the same user and dataset returns the original run with `X-Idempotency-Replayed: true` and no duplicate alert.
- Ingest endpoints share a per-user sliding-window rate limit (`60/min` by default); responses include `X-RateLimit-Remaining` and `429` includes `Retry-After`.
- Errors use `{"detail": "..."}`. Cross-user resource IDs return `404`. `PATCH /datasets/{id}` accepts name, SLA interval, rule config, and source config. Omitting `auth_token` keeps the stored token; sending an empty string clears it.

### Production notes

- The Docker image runs as non-root user `dataguard` (UID 10001), stores SQLite at `/data/dataguard.db` with a `/data` volume, and includes a `/health` healthcheck. `docker-compose.yml` runs the API with PostgreSQL 16 and Redis 7.
- For production, set `ENVIRONMENT=production`, a long random `JWT_SECRET`, and a managed PostgreSQL `DATABASE_URL`. Keep one app worker, run behind a TLS reverse proxy or load balancer, and disable demo login or keep `DEMO_LOGIN_MAX_PER_HOUR` conservative.
- The container starts Uvicorn with `--proxy-headers --forwarded-allow-ips=*`, so client IPs are read from `X-Forwarded-For`; only expose it behind a trusted proxy.
- Live API pulls fetch arbitrary configured URLs server-side and follow redirects. There is no private-IP allow/deny list, so restrict outbound access or egress in shared deployments.
- Tables are created with SQLAlchemy `create_all` on startup; there is no migration tool. Plan schema changes accordingly.
- An AWS deployment typically uses EC2 running Docker behind Caddy or an ALB, private RDS PostgreSQL, S3 `ObjectCreated` events invoking a small Lambda that posts objects to `/api/v1/triggers/s3/{dataset_id}` with `X-Trigger-Token`, CloudWatch logs and alarms, SSM Session Manager, and SSM Parameter Store or Secrets Manager for secrets.

</details>

## Testing

```bash
ruff check .
python -m pytest -q                 # 55 tests
python scripts/benchmark.py --rows 250000
```

Tests run against a temporary SQLite database with the LLM disabled and cover validation policies, quarantine and replay, uploads, API pulls, S3 triggers, JSON conversion, live streaming, retention, demo workspaces, idempotency, rate limits, SLA alerts, run history, BYOK, and user isolation.

The benchmark validates 250,000 generated rows (~11 MB, 0.5% soft-invalid) against all three checks in one pass. On the development machine (Python 3.14, Polars 2.1.0) it completes in about 1.06 seconds (~235,000 rows/s): overall `WARNED`, Strict `BLOCKED`, Balanced `WARNED`, Baseline `PASSED`. Numbers depend on hardware.

<div align="center">
<br>
<sub>Built with FastAPI, Polars, SQLAlchemy, and vanilla JavaScript · <a href="LICENSE">MIT License</a></sub>
</div>
