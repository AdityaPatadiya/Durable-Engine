#!/usr/bin/env bash
# Own only the two temporary containers created by this invocation.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
PYTHON_BIN="${PYTHON_BIN:-.venv/bin/python}"
"$PYTHON_BIN" -c 'import aiokafka, redis, intellifim_schemas' || {
  echo 'Install .[test,kafka], redis, and the sibling IntelliFIM/data-plane/schemas package first.' >&2
  exit 2
}
free_port() { "$PYTHON_BIN" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'; }
KAFKA_PORT="$(free_port)"
REDIS_PORT="$(free_port)"
LAB_TAG="durable-local-$(date +%s)-$$"
KAFKA_ID=''
REDIS_ID=''
cleanup() {
  if [ -n "$KAFKA_ID" ]; then docker rm -f "$KAFKA_ID" >/dev/null; fi
  if [ -n "$REDIS_ID" ]; then docker rm -f "$REDIS_ID" >/dev/null; fi
}
trap cleanup EXIT INT TERM
KAFKA_ID="$(docker run -d --name "${LAB_TAG}-kafka" --label durable-engine.local-lab=true \
  -p "127.0.0.1:${KAFKA_PORT}:${KAFKA_PORT}" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e "KAFKA_LISTENERS=PLAINTEXT://:${KAFKA_PORT},CONTROLLER://:19093" \
  -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:${KAFKA_PORT}" \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:19093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 apache/kafka:3.7.0)"
REDIS_ID="$(docker run -d --name "${LAB_TAG}-redis" --label durable-engine.local-lab=true \
  -p "127.0.0.1:${REDIS_PORT}:6379" redis:7-alpine redis-server --save '' --appendonly no)"
export DURABLE_TEST_KAFKA="127.0.0.1:${KAFKA_PORT}"
export DURABLE_TEST_REDIS="127.0.0.1:${REDIS_PORT}"
"$PYTHON_BIN" - <<'PY'
import asyncio, os
from aiokafka import AIOKafkaProducer
async def ready():
    for _ in range(45):
        producer=AIOKafkaProducer(bootstrap_servers=os.environ['DURABLE_TEST_KAFKA'], request_timeout_ms=1000)
        try:
            await producer.start()
            return
        except Exception:
            await asyncio.sleep(1)
        finally:
            await producer.stop()
    raise SystemExit('The isolated Kafka broker did not become ready')
asyncio.run(ready())
PY
mkdir -p output/platform/validation
"$PYTHON_BIN" -m pytest tests/integration/test_live_attachments.py --no-cov -q \
  --junitxml=output/platform/validation/live-attachments.xml
