<div align="center">

# DataGuard

**Data quality, quarantine, and freshness monitoring for live data pipelines.**

Catch bad rows before they reach downstream systems. Validate uploads, HTTP feeds, and S3 events in one Polars pass, inspect every failure, and keep SLA freshness visible in real time.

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

![DataGuard dashboard](docs/screenshots/dashboard-stopped.png)

## Features

<table>
<tr>
<td width="50%" valign="top">

### Three checks, one pass

Every file is evaluated against **Strict**, **Balanced**, and **Baseline** policies in the same Polars scan. Overall status follows Balanced: hard failures block, soft failures up to 2% warn, and clean batches pass.

</td>
<td width="50%" valign="top">

### Quarantine with context

Invalid rows are stored with their row number, raw values, and exact failure labels. Filter by run, inspect the evidence, and mark rows as replayed when handled.

</td>
</tr>
<tr>
<td width="50%" valign="top">

### Live HTTP feeds

API datasets pull every second by default into a rolling 15-minute window. Unchanged payloads are skipped by content hash, and expired points remove their linked runs and snapshots.

</td>
<td width="50%" valign="top">

### S3 event triggers

Connect a bucket notification and Lambda to a token-authenticated trigger endpoint. DataGuard needs no AWS credentials and never polls your bucket.

</td>
</tr>
<tr>
<td width="50%" valign="top">

### SLA heartbeat and alerts

A background heartbeat checks freshness every minute, raises one deduplicated <code>FRESHNESS_BREACH</code> alert per outage, records quality alerts, and sends optional Slack or Discord webhooks.

</td>
<td width="50%" valign="top">

### Dataset-scoped Copilot

Debug failures with your own OpenAI, Gemini, Claude, Groq, NVIDIA, or DeepSeek key. Tools are read-only and scoped to one dataset; keys are encrypted at rest and never logged.

</td>
</tr>
</table>

- **Data Quality profiles:** six-dimension scorecard plus column types, null counts, distinct counts, ranges, samples, and top values.
- **Live tracking chart:** a visual representation of data movement with a metric dropdown for numeric columns; selection survives live updates.
- **Plain-English rules:** generate validated rule contracts through an LLM or the deterministic offline parser.
- **Three themes and persistent demos:** Midnight, Daylight, and Ember themes; per-device demo workspaces keep their data for 24 hours by default.

## Screenshots

| Dataset-scoped Copilot | S3 trigger setup |
|:---:|:---:|
| <img src="docs/screenshots/copilot.png" alt="Copilot chat with a connected AI provider" width="100%"> | <img src="docs/screenshots/s3-trigger.png" alt="S3 trigger panel with token and curl example" width="100%"> |
| Ask about failures and SLA status with tool calls restricted to the open dataset. | Configure a bucket and copy the trigger token or ready-to-run curl command. |

<details>
<summary><strong>More screenshots</strong> — live tracking chart and sidebar menu</summary>
<br>

| Live tracking chart, frozen on stop | Sidebar dataset menu |
|:---:|:---:|
| <img src="docs/screenshots/chart-frozen.png" alt="Live data tracking chart frozen after Stop pull" width="100%"> | <img src="docs/screenshots/sidebar-menu.png" alt="Sidebar dataset menu with Rename and Delete" width="100%"> |

</details>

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
| **Balanced** | No hard failures, soft failures are at most 2% of rows, and file is non-empty | `PASSED` / `WARNED` / `BLOCKED` |
| **Baseline** | Required columns exist and the file has at least one row | `PASSED` / `BLOCKED` |

The overall run status follows **Balanced**. Above 2% soft failures blocks; exactly 2% warns. Zero-row and header-only files are blocked by every check. Invalid rows are quarantined for `WARNED` and `BLOCKED` runs.

Supported formats are `.csv`, `.parquet`, and `.json`. JSON is converted to CSV before validation, and uploads or API responses are streamed to a temporary file rather than loaded into memory at once. Marking a quarantined row as replayed records that it was handled; it does not re-ingest the row.

The **Data Quality** tab scores the latest run across Accuracy, Completeness, Consistency, Validity, Uniqueness, and Timeliness, alongside full column profiles.

## Data sources

| Source | How it arrives | Auth |
|---|---|---|
| **Upload** | Dashboard dropzone or `POST /api/v1/ingest/{dataset_id}` | JWT |
| **Live data API** | One-off pull or background per-second streaming from an HTTP(S) endpoint | JWT |
| **S3 trigger** | Your S3 event pipeline or Lambda POSTs the object as multipart `file` | `X-Trigger-Token` |

Live API datasets accept CSV, Parquet, or JSON responses and support optional upstream auth headers. Streaming keeps a rolling window of 1–15 minutes (default 15), skips unchanged payloads by SHA-256 hash, backs off for 15 seconds after failures, and stops immediately on **Stop pull**.

S3 trigger tokens are generated per dataset and returned only in the owner-scoped dataset detail response:

```bash
curl -X POST "http://localhost:8000/api/v1/triggers/s3/$DATASET_ID" \
  -H "X-Trigger-Token: $TRIGGER_TOKEN" \
  -F "file=@data.csv"
```

## Architecture

```mermaid
flowchart LR
    subgraph sources["Sources"]
        U["Manual uploads"]
        H["HTTP APIs"]
        S["S3 events"]
    end

    L["Trigger Lambda"]

    subgraph app["DataGuard"]
        A["Auth · rate limits · idempotency"]
        ST["Live scheduler"]
        V["Polars validation"]
        Q["Runs · profiles · quarantine · alerts"]
        HB["SLA heartbeat · retention"]
    end

    DB[("SQLite / PostgreSQL")]
    UI["Live dashboard"]
    AI["Dataset-scoped Copilot"]

    U --> A --> V
    H --> ST --> V
    S --> L -->|"X-Trigger-Token"| A
    V --> Q --> DB
    HB --> DB
    DB --> UI
    DB --> AI
```

- **One shared state layer:** SQLite or PostgreSQL for durable data; in-memory cache, rate limiting, and idempotency by default, or Redis when `REDIS_URL` is set.
- **In-process background work:** the live scheduler and SLA heartbeat run inside the FastAPI lifespan, so keep one app worker or instance.
- **Owner-scoped everywhere:** datasets, runs, quarantine rows, alerts, live snapshots, and Copilot tools are isolated per user; cross-user IDs return `404`.
- **Secrets stay masked:** API auth tokens are never returned, S3 trigger tokens appear only in the owner's dataset detail, and BYOK keys are encrypted with a key derived from `JWT_SECRET`.

## Run locally

```bash
git clone https://github.com/trinay126/DataGuard.git
cd DataGuard
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
./start.sh
```

Open <http://localhost:8000> and click **Try a demo workspace**, or register a new account. SQLite and an in-memory cache are used by default, so no `.env` file or database server is required.

<details>
<summary><strong>Docker, configuration, API, and AWS deployment notes</strong></summary>
<br>

- **Docker:** `docker build -t dataguard . && docker run --rm -p 8000:8000 -v dataguard-data:/data dataguard`
- **Full stack:** `docker compose up --build` runs the API with PostgreSQL 16 and Redis 7.
- **Configuration:** all settings are environment variables; see [`.env.example`](.env.example) for defaults and descriptions.
- **Production basics:** set `ENVIRONMENT=production`, a long random `JWT_SECRET`, a managed PostgreSQL `DATABASE_URL`, and `DEMO_LOGIN_ENABLED=false` for private deployments. Run behind a TLS reverse proxy and keep one app worker.
- **API reference:** Swagger UI is served at `/docs`, ReDoc at `/redoc`, and the health check at `/health` when the app is running.
- **AWS outline:** EC2 runs the Docker image behind Caddy or an ALB; RDS PostgreSQL sits in private subnets; S3 `ObjectCreated` events invoke a Lambda that posts objects to `/api/v1/triggers/s3/{dataset_id}` with `X-Trigger-Token`; CloudWatch handles logs and alarms, with SSM Session Manager and Parameter Store for access and secrets.
- **Schema changes:** tables are created with SQLAlchemy `create_all` on startup; there is no migration tool.

</details>

## Testing

```bash
ruff check .
python -m pytest -q                 # 55 tests
python scripts/benchmark.py --rows 250000
```

Tests run against a temporary SQLite database with the LLM disabled and cover validation policies, quarantine and replay, uploads, API pulls, S3 triggers, JSON conversion, live streaming, retention, demo workspaces, idempotency, rate limits, SLA alerts, history, BYOK, and user isolation.

The benchmark validates 250,000 generated rows (~11 MB, 0.5% soft-invalid) with all three checks in one pass. On the development machine (Python 3.14, Polars 2.1.0) it completes in about 1.06 seconds (~235,000 rows/s): overall `WARNED`, Strict `BLOCKED`, Balanced `WARNED`, Baseline `PASSED`.

## Project layout

```text
app/                    FastAPI application, models, schemas, and services
frontend/               No-build SPA (index.html, styles.css, app.js)
scripts/benchmark.py    Standalone Polars validation benchmark
tests/                  Pytest suite
docs/screenshots/       README screenshots
Dockerfile · docker-compose.yml · .env.example · start.sh
```

<div align="center">
<br>
<sub>Built with FastAPI, Polars, SQLAlchemy, and vanilla JavaScript · <a href="LICENSE">MIT License</a></sub>
</div>
