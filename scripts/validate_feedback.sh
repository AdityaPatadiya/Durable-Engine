#!/usr/bin/env bash
# Ephemeral databases, loopback HTTP servers and a fresh engine workspace.
set -euo pipefail
cd "$(dirname "$0")/.."
pg='' redis=''
cleanup() {
  if [[ -n "$pg" ]]; then docker rm -f "$pg" >/dev/null; fi
  if [[ -n "$redis" ]]; then docker rm -f "$redis" >/dev/null; fi
}
trap cleanup EXIT
pg=$(docker run -d --rm -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=localtest postgres:16-alpine)
redis=$(docker run -d --rm -p 127.0.0.1::6379 redis:7-alpine)
export PALLET_STATE_REDIS_URL="redis://$(docker port "$redis" 6379/tcp)/1"
export REVIEW_TEST_DB="postgresql://postgres:localtest@$(docker port "$pg" 5432/tcp)/postgres"
export PYTHONPATH="$PWD/../IntelliFIM/data-plane/events_store/src:$PWD/../ProvenanceGuard:${PYTHONPATH:-}"
for i in {1..60}; do docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null && break; sleep .5; done
"${PYTHON_BIN:-.venv/bin/python}" scripts/validate_feedback.py
