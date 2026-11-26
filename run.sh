#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
if [ -f .env ]; then
  set -a
  source .env
  set +a
fi
exec ./venv/bin/uvicorn hub_server:app --host 0.0.0.0 --port 18060 --proxy-headers
