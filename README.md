# DataGuard

DataGuard is a self-hosted data quality and freshness monitor. It validates CSV, Parquet, and JSON from uploads, HTTP APIs, or S3 event triggers in one Polars pass, quarantines bad rows, and keeps SLA status and data movement visible in a live dashboard.

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.141-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Polars](https://img.shields.io/badge/Polars-2.1-CD792C?logo=polars&logoColor=white)](https://pola.rs/)
[![Tests](https://img.shields.io/badge/tests-55%20passing-brightgreen)](#testing)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

![DataGuard dashboard with a stopped live data fetch](docs/screenshots/dashboard-stopped.png)

## Why DataGuard

Most pipelines find out data is broken after dashboards go stale. DataGuard checks each batch before it reaches downstream systems and makes the result easy to inspect:

- **Three validation policies in one pass** — Strict, Balanced, and Baseline verdicts are stored on every run; Balanced drives the overall status.
- **Bad rows are kept, not lost** — invalid rows go to quarantine with the row number, raw values, and failure labels.
- **Live feeds are first-class** — HTTP API datasets can stream every second into a rolling 15-minute window.
- **Freshness is tracked independently** — a background heartbeat raises `FRESHNESS_BREACH` alerts when a dataset misses its SLA.
- **Copilot has read-only, dataset-scoped tools** — ask why a run failed using your own provider key or a server key.
- **No external services required** — SQLite, an in-memory cache, and a local rule parser are enough to run it.

## Quick start

Requires Python 3.11+.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./start.sh
```

Open <http://localhost:8000>. Register an account or click **Try a demo workspace**. No `.env` file is needed; copy `.env.example` to `.env` when you want to change defaults.

| Option | Command |
|---|---|
| Auto-reload during development | `./start.sh --reload` |
| Custom port | `PORT=8001 ./start.sh` |
| Docker with persistent SQLite volume | `docker build -t dataguard . && docker run --rm -p 8000:8000 -v dataguard-data:/data dataguard` |
| API + PostgreSQL 16 + Redis 7 | `docker compose up --build` |

Useful URLs: dashboard `/`, Swagger UI `/docs`, ReDoc `/redoc`, health check `/health`.

### First run

1. Open **Add dataset** and pick **Manual upload**, **Live data API**, or **S3 trigger**.
2. Give it a name and SLA interval. Rules are optional; you can write them in plain English or build them manually.
3. Send data: drop a file, click **Start pull** on an API dataset, or POST an object to an S3 trigger endpoint.
4. Check the run result, quarantine rows, and the **Data Quality** profile.
5. Optionally ask the dataset-scoped Copilot about failures.

## Screenshots

| Live tracking chart | Dataset-scoped Copilot |
|---|---|
| <img src="docs/screenshots/chart-frozen.png" alt="Live data tracking chart frozen after Stop pull" width="100%"> | <img src="docs/screenshots/copilot.png" alt="Copilot chat with a connected AI provider" width="100%"> |
| **S3 trigger panel** | **Sidebar dataset menu** |
| <img src="docs/screenshots/s3-trigger.png" alt="S3 trigger panel with token and curl example" width="100%"> | <img src="docs/screenshots/sidebar-menu.png" alt="Dataset menu with Rename and Delete" width="100%"> |

## Validation

Each dataset has an optional rule contract. An empty contract accepts any non-empty supported file.

| Rule | JSON key | Severity | Failure label |
|---|---|---|---|
| Required columns | `required_columns` | Hard | `SCHEMA(missing: col)` |
| Non-null values (empty, whitespace, `null`, `none` count as null) | `non_null_columns` | Soft | `NOT_NULL(col)` |
| Unique values (nulls ignored) | `unique_columns` | Hard | `UNIQUE(col)` |
| Regex on non-empty values | `regex_rules` | Hard | `REGEX(col)` |
| Inclusive numeric range on non-empty values | `numeric_ranges` | Soft | `RANGE(col)` |
| At least one data row | always checked | Hard | `ROW_COUNT(0)` |

Columns mentioned in a rule are automatically added to `required_columns`. Regexes must be RE2-compatible (no lookarounds or backreferences).

Every file is evaluated against all three policies during one scan:

| Policy | Passes when | Outcome |
|---|---|---|
| **Strict** | Every row passes and required columns exist | `PASSED` / `BLOCKED` |
| **Balanced** | No hard failures, soft failures are at most 2% of rows, and file is non-empty | `PASSED` / `WARNED` / `BLOCKED` |
| **Baseline** | Required columns exist and the file has at least one row | `PASSED` / `BLOCKED` |

The overall run status follows **Balanced**. Above 2% soft failures blocks; exactly 2% warns. Zero-row and header-only files are blocked by all checks. Invalid rows are quarantined for `WARNED` and `BLOCKED` runs, capped by `MAX_QUARANTINE_ROWS`, and flagged with `quarantine_truncated` when the cap is exceeded.

Supported formats are `.csv`, `.parquet`, and `.json`. JSON uploads and API responses are converted to CSV before validation so the same rules apply. Uploads and API responses are streamed to a temporary file in chunks and removed after the run.

Marking a quarantined row as **replayed** records that it was handled; it does not re-ingest the row. To reprocess data, send a corrected file as a new run.

### Data Quality

The **Data Quality** tab profiles the latest run across six dimensions:

| Dimension | What it measures |
|---|---|
| Accuracy | Share of rows conforming to the rule contract |
| Completeness | Required columns present and non-null rates |
| Consistency | Share of values matching each column's dominant type/format |
| Validity | Regex and range failures; falls back to type conformance without validity rules |
| Uniqueness | Duplicate rate on configured unique columns |
| Timeliness | Freshness against the dataset's SLA interval |

The profile also stores per-column types, null counts, distinct counts, min/max, samples, and top values (for columns with up to 20 distinct values).

## Data sources

| Source | Endpoint | Auth | Notes |
|---|---|---|---|
| `upload` | `POST /api/v1/ingest/{dataset_id}` | JWT | Manual file upload or dataset dropzone |
| `api` | `POST /api/v1/datasets/{dataset_id}/pull` | JWT | One-off pull plus optional background streaming |
| `s3` | `POST /api/v1/triggers/s3/{dataset_id}` | `X-Trigger-Token` | Called by your S3 event pipeline |

### HTTP API datasets

Configure `source_config` with:

| Field | Default | Notes |
|---|---|---|
| `endpoint_url` | required | `http://` or `https://` URL fetched server-side |
| `format` | `auto` | `auto`, `csv`, `parquet`, or `json` |
| `auth_header`, `auth_token` | empty | Optional upstream header; token is never returned by the API |
| `stream_enabled` | `true` | Pull every interval and keep a rolling window; `false` stops automatic pulling |
| `stream_interval_seconds` | `1` | 1–60 seconds |
| `stream_window_minutes` | `15` | 1–15 minutes |
| `keep_latest_only` | `false` | Replace previous runs, snapshots, quarantine rows, and alerts on each ingest |
| `retention_minutes` | `0` | Delete data older than this; `0` keeps history forever |

Streaming details:

- Each changed payload becomes a stream point linked to its validation run; unchanged payloads are skipped using a SHA-256 content hash.
- Points older than the rolling window are pruned along with their linked runs, snapshots, and quarantine rows.
- Failed fetches back off for 15 seconds instead of retrying every tick.
- **Stop pull** sets `stream_enabled=false`, freezes the tracking chart, and makes the in-flight stop take effect immediately. **Start pull** resumes and wakes the scheduler.
- Retention settings are applied on ingest, on save, and during each heartbeat.

JSON conversion handles arrays of objects, single objects, wrapped arrays, arrays of arrays, and columnar parallel arrays. Nested objects are flattened with dot keys; naming collisions get `_2`, `_3`, suffixes instead of overwriting values.

### S3 triggers

DataGuard does not call AWS APIs or poll buckets. Create an `s3` dataset with `bucket`, optional `prefix`, and optional `region`, then deliver objects from an S3 event notification (for example through Lambda):

```bash
curl -X POST "http://localhost:8000/api/v1/triggers/s3/$DATASET_ID" \
  -H "X-Trigger-Token: $TRIGGER_TOKEN" \
  -F "file=@data.csv"
```

The trigger token is generated when the dataset is created and is returned only in the owner-scoped `GET /api/v1/datasets/{dataset_id}` response. Wrong or missing tokens return `401`; using the endpoint for a non-S3 dataset returns `403`.

## Dashboard

The frontend is a no-build single-page app served from `/`, with hash routing and no CDN.

- **Global views:** Overview (SLA, alerts, runs, datasets), History (all runs with filters and pagination), and Add dataset (source → details → rules).
- **Dataset tabs:** Overview, Data Quality, History, Inspector, Copilot, and Rules & Settings.
- **Live updates:** the active view refreshes every second, pauses while a form, modal, file picker, or chat is in use, and preserves scroll position during live panel updates.
- **Live tracking chart:** a visual representation of data movement for the selected numeric column over the rolling window. When multiple numeric columns exist, the metric dropdown updates the chart immediately; stale panel swaps are deferred while the menu is open or focused.
- **Themes:** Midnight, Daylight, and Ember; the selected theme is applied before first paint to avoid flashing.
- **Demo workspaces:** a persistent per-device ID maps to an isolated 24-hour demo workspace. New workspaces start empty; returning visits recover saved data; new demo creation is rate-limited per IP. Set `DEMO_LOGIN_ENABLED=false` to disable.

Deleting a dataset permanently removes its runs, snapshots, stream points, quarantine rows, and alerts.

## SLA monitoring and alerts

- Each dataset has an SLA interval from 1 minute to one year. Every ingest updates `last_ingested_at`, including runs whose status is `BLOCKED`.
- A background heartbeat runs every `SLA_HEARTBEAT_SECONDS` (default 60s). When a dataset misses its interval, an atomic update flips `is_sla_breached` and creates one `FRESHNESS_BREACH` alert.
- A dataset is marked unhealthy when it is freshness-breached or its latest run is `BLOCKED`.
- New data clears the freshness breach and auto-resolves open `FRESHNESS_BREACH` alerts; `QUALITY_FAIL` alerts remain until resolved manually.
- Setting `WEBHOOK_URL` sends Slack/Discord-compatible JSON payloads on freshness breaches.
- `GET /api/v1/sla/status` is cached per user for `SLA_CACHE_TTL_SECONDS` and returns `X-Cache: HIT|MISS`.

Only one app worker or instance should run until the in-process heartbeat and live scheduler are extracted into a dedicated process.

## AI features

**Rule generator** — `POST /api/v1/ai/generate-contract` turns plain English into a validated `RuleConfig`. It uses the user's BYOK settings or server `LLM_*` key when available, and falls back to a deterministic local parser so rules can still be generated offline.

**Copilot** — `POST /api/v1/ai/chat` answers through the user's BYOK provider or server key. Without either, it reports that AI is not configured instead of inventing an answer. When `dataset_id` is supplied, ownership is checked and every tool call is restricted to that dataset. The four read-only tools are:

- `get_dataset_sla_stats`
- `get_recent_failed_runs`
- `get_quarantine_samples`
- `get_column_profile`

Supported BYOK providers: OpenAI, Google Gemini, Claude (Anthropic), Groq, NVIDIA, and DeepSeek. Keys are Fernet-encrypted at rest with a key derived from `JWT_SECRET`, scoped per user, masked in responses, and never logged. Resolution order: user BYOK key → server `LLM_API_KEY` → unavailable.

## API

All routes are under `/api/v1` except `/health`. Authenticated routes expect `Authorization: Bearer <JWT>`. Full request and response schemas are available in Swagger at `/docs`.

| Area | Endpoints |
|---|---|
| Auth | `POST /auth/register`, `POST /auth/login`, `POST /auth/demo` |
| Datasets | `POST /datasets/register`, `GET /datasets`, `GET /datasets/{id}`, `PATCH /datasets/{id}`, `DELETE /datasets/{id}` |
| Ingestion | `POST /ingest/{id}`, `POST /datasets/{id}/pull`, `POST /triggers/s3/{id}` |
| Live data | `GET /datasets/{id}/live`, `GET /datasets/{id}/live/stream` |
| Runs and quality | `GET /runs`, `GET /runs/{run_id}/data`, `GET /sla/status` |
| Quarantine | `GET /quarantine/{dataset_id}`, `POST /quarantine/{row_id}/replay`, `POST /quarantine/{dataset_id}/replay-all` |
| Alerts | `GET /alerts`, `PATCH /alerts/{alert_id}/resolve` |
| AI | `POST /ai/generate-contract`, `POST /ai/chat`, `GET/PUT/DELETE /ai/byok`, `POST /ai/byok/test` |

Example:

```bash
BASE=http://localhost:8000/api/v1

TOKEN=$(curl -s -X POST "$BASE/auth/register" \
  -H "Content-Type: application/json" \
  -d '{"email":"you@example.com","password":"password123"}' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

DATASET_ID=$(curl -s -X POST "$BASE/datasets/register" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"name":"orders","source_type":"upload","sla_interval_minutes":60,"rule_config":{"required_columns":["id","email"],"unique_columns":["id"],"non_null_columns":["email"]}}' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")

curl -s -X POST "$BASE/ingest/$DATASET_ID" \
  -H "Authorization: Bearer $TOKEN" \
  -H "X-Idempotency-Key: orders-2026-12-24" \
  -F "file=@orders.csv" | python3 -m json.tool
```

- Ingest, pull, and S3 trigger accept `X-Idempotency-Key` (max 128 characters). Repeating the same key for the same user and dataset returns the original run with `X-Idempotency-Replayed: true` and no duplicate alert.
- Ingest endpoints share a per-user sliding-window rate limit (`60/min` by default); responses include `X-RateLimit-Remaining` and `429` includes `Retry-After`.
- Errors use `{"detail": "..."}`. Cross-user resource IDs return `404`.
- `PATCH /datasets/{id}` accepts name, SLA interval, rule config, and source config. Omitting `auth_token` keeps the stored token; sending an empty string clears it.

## Configuration

Every setting has a working default. The full list lives in [`.env.example`](.env.example).

| Variable | Default | Notes |
|---|---|---|
| `ENVIRONMENT` | `local` | Deployment label, e.g. `production` |
| `DATABASE_URL` | `sqlite+aiosqlite:///./dataguard.db` | `postgres://` and `postgresql://` are converted to `postgresql+asyncpg://` automatically |
| `REDIS_URL` | empty | Empty uses in-memory cache, rate limiter, and idempotency store |
| `PORT` | `8000` | Server port |
| `JWT_SECRET` | dev placeholder | Change for any shared deployment; also derives BYOK encryption |
| `JWT_EXPIRE_MINUTES` | `720` | JWT lifetime (12 hours) |
| `CORS_ORIGINS` | empty | Comma-separated origins; empty allows same-origin only |
| `SLA_HEARTBEAT_SECONDS` | `60` | Freshness and retention sweep interval |
| `LIVE_STREAM_SCHEDULER_ENABLED` | `true` | Enables automatic live pulling |
| `LIVE_PULL_TICK_SECONDS` | `30` | Idle scheduler wake interval cap |
| `RATE_LIMIT_MAX_REQUESTS` / `RATE_LIMIT_WINDOW_SECONDS` | `60` / `60` | Per-user ingest rate limit |
| `MAX_UPLOAD_MB` | `100` | Upload and API response size limit |
| `MAX_QUARANTINE_ROWS` | `10000` | Quarantine rows stored per run |
| `DEMO_LOGIN_ENABLED` | `true` | Enables `POST /auth/demo`; `false` returns `404` |
| `DEMO_LOGIN_TTL_HOURS` | `24` | Demo workspace lifetime |
| `DEMO_LOGIN_MAX_PER_HOUR` | `10` | New demo workspaces per client IP per hour |
| `LLM_API_KEY` | empty | Optional server-side Copilot key |
| `LLM_BASE_URL` | `https://api.groq.com/openai/v1` | OpenAI-compatible endpoint for the server key |
| `LLM_MODEL` | `openai/gpt-oss-120b` | Model used with the server key |
| `WEBHOOK_URL` | empty | Optional Slack/Discord-compatible freshness webhook |

## Deployment

The Docker image runs as non-root user `dataguard` (UID 10001), stores SQLite at `/data/dataguard.db` with a `/data` volume, and includes a `/health` healthcheck. `docker-compose.yml` runs the API with PostgreSQL 16 and Redis 7.

For production:

- Set `ENVIRONMENT=production`, a long random `JWT_SECRET`, and a managed PostgreSQL `DATABASE_URL`.
- Keep a single app process. The SLA heartbeat and live scheduler run in the FastAPI lifespan.
- Put the app behind a TLS reverse proxy or load balancer. The container starts Uvicorn with `--proxy-headers --forwarded-allow-ips=*` so client IPs are read from `X-Forwarded-For`; only expose it behind a trusted proxy.
- Disable demo login or keep a conservative `DEMO_LOGIN_MAX_PER_HOUR`.
- Restrict outbound access if users should not be able to make the server fetch arbitrary URLs.

An AWS deployment typically uses:

- **VPC:** public subnet for EC2, private subnets for RDS, security-group references between them.
- **EC2:** Docker-hosted app behind Caddy or an ALB; no SSH port needed when using SSM Session Manager.
- **RDS for PostgreSQL:** private, encrypted, backed up.
- **S3 + Lambda:** S3 `ObjectCreated` event invokes a small Lambda that POSTs the object as multipart `file` to `/api/v1/triggers/s3/{dataset_id}` with `X-Trigger-Token`.
- **IAM and SSM:** instance role for Session Manager and CloudWatch; secrets in SSM Parameter Store or Secrets Manager.
- **CloudWatch:** container/Lambda log groups with retention, plus alarms for EC2 status, RDS CPU/storage, and Lambda errors.

Tables are created with SQLAlchemy `create_all` on startup; there is no migration tool. Plan schema changes accordingly.

## Architecture

```mermaid
flowchart LR
    U[Uploads] --> API[FastAPI /api/v1]
    A[Live HTTP APIs] --> SCHED[Live pull scheduler]
    S3[S3 ObjectCreated] --> L[Lambda] --> TRIG[Token-auth trigger endpoint]
    SCHED --> ING[Stream to temp file]
    API --> ING
    TRIG --> ING
    ING --> VAL[Polars validation<br/>Strict · Balanced · Baseline]
    VAL --> DB[(SQLite / PostgreSQL)]
    DB --> UI[SPA dashboard]
    DB --> AI[Dataset-scoped Copilot]
    HB[SLA heartbeat + retention] --> DB
```

- The request path is: authenticate → rate limit → ownership check → idempotency replay → stream to temp file → validate → persist.
- Cache, rate limiting, and idempotency use memory by default or Redis when `REDIS_URL` is set. If Redis becomes unreachable, the app falls back to memory.
- SPA responses send `Cache-Control: no-cache`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: strict-origin-when-cross-origin`. No Content-Security-Policy is set because the UI uses inline event handlers.
- Live API pulls fetch arbitrary configured URLs server-side and follow redirects. There is no private-IP allow/deny list; limit access or egress in shared deployments.

## Testing

```bash
ruff check .
python -m pytest -q      # 55 tests
python scripts/benchmark.py --rows 250000
```

Tests run against a temporary SQLite database with the LLM disabled. They cover validation policies, quarantine and replay, uploads, API pulls, S3 triggers, JSON conversion, streaming windows, retention, demo workspaces, idempotency, rate limiting, SLA alerts, run history, BYOK, and cross-user isolation.

The benchmark validates a generated 250,000-row CSV (about 11 MB, 0.5% soft-invalid) using all three checks. On the development machine (Python 3.14, Polars 2.1.0) it completes in about 1.06 seconds (~235,000 rows/s) with overall `WARNED`; Strict `BLOCKED`, Balanced `WARNED`, Baseline `PASSED`. Numbers depend on hardware.

## Project layout

```text
app/
  main.py                  FastAPI app, /health, lifespan workers, static SPA
  api/v1/routes.py         All /api/v1 endpoints
  core/                    Settings, async database, cache/Redis, auth/security
  models/db.py             Users, datasets, runs, snapshots, stream points, quarantine, alerts
  schemas/contracts.py     Pydantic request/response schemas
  services/
    validator.py           Polars validation, profiles, quarantine selection
    ingestion.py           Persistence, retention, alerts, idempotent replay
    sources.py             HTTP fetching and JSON → CSV conversion
    live_scheduler.py      Per-second streaming, dedupe, rolling-window pruning
    sla.py / sla_worker.py SLA snapshots and freshness heartbeat
    demo.py                Demo workspace identity and expiry cleanup
    llm_providers.py       BYOK storage and provider adapters
    ai_agent.py            Rule generator and Copilot tools
frontend/                  No-build SPA (index.html, styles.css, app.js)
scripts/benchmark.py       Standalone validation benchmark
tests/                     Pytest suite
Dockerfile · docker-compose.yml · .env.example · start.sh
```

## License

MIT. See [LICENSE](LICENSE).
