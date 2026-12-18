#!/usr/bin/env bash
# Launch DataGuard from any working directory.
#   ./start.sh              -> http://localhost:8000
#   ./start.sh --reload     -> auto-reload for development
#   PORT=8001 ./start.sh    -> custom port
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

exec "${PYTHON:-python3}" -m uvicorn app.main:app \
  --host "${HOST:-0.0.0.0}" \
  --port "${PORT:-8000}" \
  "$@"
