FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PORT=8000

WORKDIR /app

# curl powers the container healthcheck; everything else ships as wheels.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN pip install --upgrade pip && pip install -r requirements.txt

COPY app ./app
COPY frontend ./frontend

# Non-root runtime user. /data is a writable volume for the default SQLite file.
RUN useradd --create-home --uid 10001 dataguard \
    && mkdir -p /data \
    && chown -R dataguard:dataguard /app /data

USER dataguard

# Default to a persistent SQLite file in the volume. Set DATABASE_URL to a
# postgres:// URL at deploy time to switch to PostgreSQL — no code changes.
ENV DATABASE_URL=sqlite+aiosqlite:////data/dataguard.db
VOLUME ["/data"]
EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${PORT}/health" || exit 1

# --proxy-headers: behind a trusted reverse proxy/load balancer, uvicorn
# honours X-Forwarded-For so per-IP rate limiting (demo login) sees real
# clients instead of the proxy. Only safe when the proxy is the sole ingress
# (enforce at the network/security-group layer). Single worker is intentional:
# the SLA heartbeat and live-pull scheduler run in-process, so do not scale
# replicas/workers yet.
CMD ["sh", "-c", "uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000} --proxy-headers --forwarded-allow-ips=*"]
