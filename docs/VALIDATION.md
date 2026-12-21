# Local validation

Validated on this laptop on 2026-12-02. These checks exercise local correctness
boundaries; they are not availability, production load or power-loss certification.
The implementation and all artifacts stayed local.

## Results

| Check | Observed outcome |
|---|---|
| Default automated suite | 123 passed, 4 opt-in live-broker tests skipped |
| Isolated live attachment suite | 5 passed: IntelliFIM Kafka offsets/dedup, rejected source acceptance, Kafka destination, gRPC bytes and real ProvenanceGuard alert publication |
| Ruff | New platform, SDK, example, new tests and modified server/CLI pass |
| Mypy | All 11 new platform/client modules pass strict project settings |
| Browser | Publish, inspect, pipeline revisions, measured failure lab, integrity checks, existing file demo, mobile overflow and no JavaScript errors |
| Browser recovery | Uncertain replay without force is rejected; verified completion records an operator assertion without another receiver call |
| Failure lab | All five assertions pass, including a real abrupt worker exit and one committed receiver row across recovery |
| Packaging | Both engine and independent client wheels build; installed engine wheel contains dashboard assets and passes the real failure lab |
| Docker | One non-root dashboard/API container starts ready, reports SQLite 3.46.1 / DELETE / FULL, and passes local failure experiments |
| Shared host/container storage | Host file importer respects persisted rollback mode and imports ten sample records into the container's journal |
| Restart | Workspace data and completed destination outcomes survive a container restart |

Machine-readable records and raw logs live under
`output/platform/validation/`, with the final command-line lab report at
`output/platform/final-lab-report.json`. The local output directory is ignored by
Git. [validation-report.json](validation-report.json) records the final measured
summary; screenshots are in [images/](images/).

The full suite includes simultaneous claims by two real worker processes,
transactional acceptance rollback, content-based import resume, stale-worker
fencing, per-entity ordering around a failed request, preserved immutable bytes
across pipeline revisions, offline producer outbox reopening, manual recovery
controls, API authentication/HMAC and actual IntelliFIM schema validation.

The order-service test uses a real HTTP receiver that commits its order and
receipt together, loses its first response, and prevents a stale order version
from overwriting the latest one. Retry-exhaustion regressions preserve uncertainty
from an earlier possible effect, including a later connection failure and a
crash on the last allowed attempt. Schema migration preserves payload hashes.

## Reproduce the checks

```bash
.venv/bin/python -m pip install -e '.[test]' -e clients/python
.venv/bin/python -m pytest --no-cov
.venv/bin/python -m durable_engine lab
.venv/bin/ruff check src/durable_engine/durable clients/python/src \
  tests/integration/test_durable_platform.py tests/integration/test_live_attachments.py \
  examples src/durable_engine/__main__.py src/durable_engine/dashboard/server.py
.venv/bin/python -m mypy src/durable_engine/durable clients/python/src --follow-imports=silent
.venv/bin/python -m build --wheel
.venv/bin/python -m build --wheel clients/python
```

For live attachments, use Python 3.12+ and install the optional packages:

```bash
.venv/bin/python -m pip install -e '.[test,kafka]' redis
.venv/bin/python -m pip install -e ../IntelliFIM/data-plane/schemas
# Only the actual ProvenanceGuard producer test needs its existing web3 dependency:
.venv/bin/python -m pip install 'web3>=6,<8'
bash scripts/validate_live.sh
```

The script starts its own Kafka and Redis containers with loopback-only, temporary
ports and removes those exact container IDs on exit. It does not reuse the
projects' running brokers, clear their topics, or start their application stacks.
The schema test skips if the sibling IntelliFIM package is absent. The
ProvenanceGuard producer test requires that sibling checkout and its dependencies.
Do not point opt-in tests directly at production brokers.

For browser validation, start a host-based preview with isolated workspace data:

```bash
.venv/bin/durable-engine serve --port 8098 --data-dir output/platform/preview
# Another terminal, with Playwright available:
PLAYWRIGHT_MODULE=/path/to/node_modules/playwright node scripts/validate_dashboard.cjs
```

`DURABLE_TEST_URL` overrides the preview address, and `CHROME_PATH` overrides the
system Chrome executable. The recovery browser test starts a temporary HTTP
receiver on the host, so use a host-based engine for that test. The script writes
sample events and test pipelines into the preview workspace and saves screenshots
under `docs/images/`. It is not a read-only production smoke test.

## Scope and remaining limits

The original suite still exercises the original in-memory fan-out engine. The
new tests separately establish the durable API path's guarantees. Original
circuit breakers and legacy checkpoint files do not become durable delivery
state simply because the same dashboard can display them.

Live Cassandra, DynamoDB and RabbitMQ were not validated in this session. The
platform reuses their existing adapters with conservative uncertainty; optional
drivers and receiver-specific validation are still required. No IntelliFIM
attack scenario, security response, ProvenanceGuard chain transaction, cloud
service or deployment pipeline was run.

There is no multi-host consensus, independent audit anchoring, disaster-recovery
certification, completed-data retention policy, exported tracing spans or hosted
multi-tenant security model. Those require additional engineering and measured
validation; the project does not infer them from its local crash tests.


## Business workspace — 2026-12-03

The complete default suite now reports **146 passed, 4 optional live-service tests
skipped**, including **23 business workspace tests**. Ruff, formatting and strict
Mypy checks pass (Python 3.12 type target, 79 source files).

The native browser walkthrough passes visual builder creation/save, edited manager
approval, dependent fulfillment, case search/notes, partner PDF upload, PO validation
and review, two-way sync preview/apply/manual resolution, guided HTTP action setup,
and a mobile overflow check. The existing delivery-tool browser walkthrough also
passes publishing, inspection, pipeline revisions, failure experiments, manual
reconciliation, the original file demo and mobile layout.

An isolated workspace inside the final Python 3.11 Docker image completes an order
workflow and an invoice workflow using an image-only PDF: local OCR extracts the
invoice fields, PO matching succeeds, and a human review releases accounts
registration. No live vendor account is used. The running app reports ready,
its integrity check passes, and dashboard asset hashes match the working tree.
Both wheels build; the engine wheel's business modules and UI match source bytes.

See [machine-readable results](business-validation-report.json), the runnable
[browser journey](../scripts/validate_business.cjs), and the
[business setup guide](BUSINESS_WORKSPACE.md). Generated browser evidence remains
in ignored `output/business-browser/`; the production-style local dashboard stays
on port 8088. No changes from this round have been committed or pushed.
