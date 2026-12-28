# Parakh

**Check every supplier invoice before you pay it.**

Parakh compares each supplier invoice with its purchase order and the goods
actually received (three-way match). It flags duplicate invoices, changed payment
details, unusual totals and GST registration problems, sends the invoice for
approval, and posts approved invoices to TallyPrime, Zoho Books or SAP Business
One. Suppliers send invoices through the supplier portal or by email.

It is built for Indian MSMEs that buy from many suppliers (manufacturers,
distributors and wholesalers) and for the CA firms that keep their books.

**[Invoice audit](docs/INVOICE_AUDIT.md)** checks an exported purchase register
(Tally Excel or CSV) for bills entered twice and GST problems and produces a
shareable report of the money at risk, with no setup and without storing the
file. Run `durable-engine audit register.xlsx --report report.html` or open
**Invoice audit** in the dashboard.

The dashboard sidebar shows the product pages: **Home**, **Invoices**,
**Approvals**, **Orders**, **Invoice audit**, **Approval flows**,
**Integrations** and **Settings**.
Technical pages (delivery ledger, event explorer, event routing, templates,
connections, two-way sync, failure lab and the file fan-out demo) form the
**engine console**. Turn it on under **Settings → Show engine console**. Those
pages stay reachable by URL either way, for example `/#ledger`. Hiding them is a
navigation choice, not access control.

## Durable Engine underneath

Parakh runs on **Durable Engine**, the workflow and delivery engine in this
repository. The Python package, the `durable-engine` command and the
`DURABLE_ENGINE_*` settings keep the engine's name.

Publish an event from your application, deliver it to several services, and keep
a durable record of each destination's outcome. When a service fails or a worker
crashes, recover the unfinished delivery without rerunning the entire batch.
When an outcome cannot be established, the engine keeps that uncertainty visible
instead of silently assuming a request never happened.

Build conditional workflows, connect application actions, collect approvals,
verify partner documents and synchronize selected application data. Follow each
order, shipment or incident in one business case.

**[Try a shipment inspection or incident investigation](docs/UNIFIED_EXECUTION.md)**.
Select **Shipment inspection** or **Security investigation** on **Engine overview** to see a live
example in a temporary workspace. Use **Event routing → Install local examples**
for a hands-on review. File batches, workflow actions, fan-out jobs and sync
writes share the delivery ledger.

![Visual workflow builder](docs/images/workflow-builder.png)

The project now has a persistent acceptance journal, independent destination jobs,
immutable replay, worker leases and fencing, receipt reconciliation, per-entity
ordering, shared rate gates, a Python client outbox, and a local failure lab.
It includes working attachment boundaries for the sibling IntelliFIM and
ProvenanceGuard projects, plus a real order-service receiver example.

This is a single-host engineering project with measured recovery experiments.
It does not claim a production uptime SLA or universal exactly-once delivery.
The standalone file engine remains available through the original CLI.

## Run locally

Python 3.11+; Python 3.12 is recommended for the optional IntelliFIM schemas.
No Node.js build or external infrastructure is needed for the default platform.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -e '.[test]' -e clients/python
.venv/bin/durable-engine serve
```

Open **[Home](http://127.0.0.1:8088)**, download the sample invoice and follow
the [invoice walkthrough](docs/BUSINESS_WORKSPACE.md#an-invoice-walkthrough). Review decisions in **Approvals** and follow each
purchase order in **Orders**. Edit connected blocks in **Approval flows**.

With the engine console switched on, follow runs in **All activity**, trace
events and receipts in **Event explorer**, configure live review feedback in
**[Integration map](http://127.0.0.1:8088/#map)** and use **Templates** to
install an order fulfillment flow, shipment-change approval, IntelliFIM
investigation ticket, supplier-invoice exchange or two-way stock synchronization.
The engine's guided shipment and security examples are on **Engine overview**. Suppliers upload through **[the supplier portal](http://127.0.0.1:8088/partner)**.

Open **[Invoices](http://127.0.0.1:8088/#documents)** to record
warehouse receipts, check invoices against ordered and accepted quantities,
inspect duplicate warnings and compare corrected submissions. See the
[three-way matching walkthrough](docs/INVOICE_CONTROLS.md).
**Document screening** shows local AI suggestions, payment-risk signals and
supplier PDF signature checks. See the [screening walkthrough](docs/DOCUMENT_SCREENING.md)
for a test invoice, certificate setup and the local model installation command.

Administrators can open **Invoices → Email & GST** to route incoming
invoices, send approval or rejection emails and require an active supplier GST
registration. Try the [saved email](examples/payables/rivermill.eml) in a disposable
workspace using the [partner services guide](docs/PARTNER_SERVICES.md).

Open **Invoices → Invoice exchange** to export approved invoices as
UN/EDIFACT D.96A, SAP Business One JSON, a TallyPrime XML voucher or a Zoho Books bill.
The [invoice exchange guide](docs/INVOICE_EXCHANGE.md) covers the sample invoice,
optional ERP connections, delivery history and recovery.

The SQLite template library includes five starters. To reuse a saved workflow,
open **Templates → Save workflow as template**. Order and invoice forms can
use your saved products and purchase orders. Set `DURABLE_ENGINE_EXAMPLES=0`
before initializing a new workspace to skip fictional business records.

The **[business workspace guide](docs/BUSINESS_WORKSPACE.md)** includes all eight
features, examples, external API contracts, account roles and a complete invoice
walkthrough. Existing **Delivery ledger**, **Connections**, **Failure lab** and the
file fan-out demo remain available. Local example applications persist records;
configure HTTP connectors to call external applications.

Choose either a host process or Docker on port 8088:

```bash
docker compose -f docker-compose.dashboard.yml up --build -d
```

That runs **one container**. The compose file publishes only to host loopback
and persists workspace files under `output/dashboard/`. It runs as UID/GID 1000
by default; set LOCAL_UID/LOCAL_GID for another host account. The original
compose stack is a separate optional infrastructure demo.

The API and worker share `output/dashboard/platform/journal.sqlite3` by default.
The local receiver uses `receiver.sqlite3` in that directory. Existing mock file
runs keep their separate run directories. Keep workspace storage when restarting.

## Attach an application

Install only the independent client in the application's environment:

```bash
python -m pip install -e /path/to/Durable-Engine/clients/python
```

```python
from durable_engine_client import Client

client = Client("http://127.0.0.1:8088", pipeline="local-demo")
acceptance = client.publish(
    {"order_id": "ORD-42", "status": "created"},
    event_id="order-42-created",     # reuse for a retry of this same event
    source="urn:my-application",
    event_type="order.created",
    subject="ORD-42",
)
print(acceptance)  # durable acceptance, not business completion
```

If the engine may be offline, persist at the producer before forwarding:

```python
from durable_engine_client import Client, SpoolingClient

with SpoolingClient("./outbox.sqlite3", Client()) as publisher:
    publisher.publish(
        {"order_id": "ORD-42"},
        event_id="order-42-created",
        source="urn:my-application",
        event_type="order.created",
        subject="ORD-42",
    )
    print(publisher.flush(timeout=5))
    print(publisher.status())
# Unacknowledged events remain on disk and resume when this spool is reopened.
```

The SDK is dependency-free and separately packaged. It does not share a
transaction with an application's own database. For that boundary, use the
application's transactional outbox and publish its committed events. Permanent
outbox rejections remain inspectable with `failed()` and can be retried with
`retry_failed(reason)` after fixing the cause.

Other languages can use the same HTTP contract:

```bash
curl -s http://127.0.0.1:8088/v1/pipelines/local-demo/events \
  -H 'Content-Type: application/json' \
  -d '{"specversion":"1.0","id":"order-42-created","source":"urn:my-app","type":"order.created","subject":"ORD-42","data":{"order_id":"ORD-42"}}'
```

Identical `(pipeline, source, id)` submissions return the original acceptance.
Different content under the same identity returns `409`.

## A real service and a useful failure case

```bash
# Terminal 1: platform
.venv/bin/durable-engine serve

# Terminal 2: receiver; intentionally lose its first response after committing
.venv/bin/python examples/order_service.py --drop-first-response

# Terminal 3: install the HTTP + archive pipeline
.venv/bin/durable-engine pipeline config/pipelines/orders.yaml
.venv/bin/python - <<'PY'
from durable_engine_client import Client
Client(pipeline="orders").publish(
    {"order_id": "ORD-42", "version": 2, "status": "fulfilled"},
    event_id="order-42-version-2", source="urn:orders", event_type="order.updated", subject="ORD-42",
)
PY
curl -s http://127.0.0.1:8090/orders
```

The order service updates its projection and commits a receipt atomically. The
engine can recover the lost response through receipt lookup, and an older order
version cannot overwrite the newer one. See each destination's attempts and
receipt in the ledger. This illustrates a receiver contract your own services
can implement; it is not a complete shopping platform.

Inside Docker, loopback refers to the container. Use a reachable service hostname
for a separate receiver, or run this example with the host-based engine.

## Your other projects

- **IntelliFIM:** an independent manual-commit Kafka subscriber consumes canonical
  security events, preserves their original payload and commits each source
  offset only after durable engine acceptance. Existing security services and
  detection logic remain independent.
- **ProvenanceGuard:** optional producer hooks capture simulator sensor packets,
  simple-agent alerts and blockchain feedback in a local client outbox. The
  existing Redis path remains available. Enable with `DURABLE_ENGINE_URL` after
  installing the small client in that project's environment.

Optional feedback sends approved investigation verdicts back to IntelliFIM
and pallet decisions back to ProvenanceGuard. Follow the
[setup guide](docs/INTEGRATIONS.md#return-approved-decisions) to enable either service.

## Commands and API

```bash
# Install/update an immutable pipeline revision
.venv/bin/durable-engine pipeline config/pipelines/local-demo.yaml

# Stream a CSV/JSONL snapshot with atomic per-record checkpoints
.venv/bin/durable-engine ingest-file samples/sample.csv --pipeline local-demo

# Attach a separate worker on this host
.venv/bin/durable-engine worker --data-dir output/dashboard/platform

# Real crash, lost-acknowledgement and corruption experiments
.venv/bin/durable-engine lab

# Verify the active journal's hashes and local audit chain
.venv/bin/durable-engine verify
```

`serve --no-worker` separates acceptance from workers. `dashboard` remains a local
UI entrypoint and now also mounts the durable API. Running without a subcommand
retains the original in-memory/file fan-out behavior, whose delivery guarantees
are different.

| Endpoint | Purpose |
|---|---|
| `PUT /v1/pipelines/{id}` | Create a new pipeline revision |
| `POST /v1/pipelines/{id}/events` | Atomic event acceptance |
| `GET /v1/deliveries` | Filtered, cursor-based delivery ledger |
| `GET /v1/deliveries/{id}` | Frozen payload, receipt and attempt history |
| `POST /v1/deliveries/{id}/replay` | Replay with an operator reason; uncertainty requires force |
| `POST /v1/deliveries/{id}/resolve` | Record external evidence and an operator reconciliation |
| `GET /v1/status`, `/v1/health` | Counts, workers and readiness |
| `GET /v1/metrics`, `/v1/verify` | Prometheus metrics and integrity verification |
| `POST /v1/lab`, `GET /v1/lab` | Isolated experiments and their evidence |
| `GET /v1/openapi.json`, `/v1/capabilities` | Machine-readable attachment contracts |

Set `DURABLE_ENGINE_TOKEN` for bearer authentication. Set
`DURABLE_ENGINE_INGRESS_SECRET` for HMAC-signed event acceptance. Pass these
explicitly to the client, or use its token/signing-secret arguments. The
IntelliFIM bridge and ProvenanceGuard attachment read these environment variables.
For browser access to a protected engine, enter the token under Connections.
For signed ingress, use the SDK or bridge; the browser publisher does not retain
or sign with the ingress secret.

## Repository structure

```text
src/durable_engine/
  business/            workflow DAGs, approvals, cases, invoice exchange, app connectors, sync
  durable/             acceptance journal, routing rules, workers, adapters, API, CLI, lab
  dashboard/           aiohttp server + native HTML/CSS/JavaScript dashboard
  ingestion/           original source readers and Record contract
  transformation/      original JSON, Protobuf, XML, Avro and CQL-map serializers
  orchestrator/        original in-memory fan-out pipeline and dispatchers
  sinks/               original mock/live transport adapters, reused where appropriate
  resilience/          original retries, circuit breakers, checkpoints and DLQ
  observability/       original metrics, health and reporting
  config/, utils/      original configuration and utilities
clients/python/        separately installable application client + persistent outbox
config/pipelines/      versioned platform configurations and attachment examples
examples/              real order service with atomic receipts and version checks
scripts/               browser and isolated live-protocol validation
tests/                original suite + durable correctness and protocol tests
docs/                 architecture, integration setup, research and validation evidence
```

The new API uses the existing serializers and several live adapters. The legacy
engine was preserved rather than silently changing its original file-run semantics.

## Validate locally

```bash
.venv/bin/python -m pytest --no-cov
.venv/bin/python -m durable_engine lab
.venv/bin/python -m mypy src/durable_engine/durable clients/python/src --follow-imports=silent

# Optional real Kafka/Redis attachment tests in disposable local containers
.venv/bin/python -m pip install -e '.[test,kafka]' redis
.venv/bin/python -m pip install -e ../IntelliFIM/data-plane/schemas
bash scripts/validate_live.sh
```

Browser verification uses Playwright and a locally started server. See
[Validation](docs/VALIDATION.md) for commands, measured outcomes and limits.

- [Architecture and guarantees](docs/PLATFORM.md)
- [Integration setup](docs/INTEGRATIONS.md)
- [Research decisions and primary sources](docs/RESEARCH.md)
- [Validation evidence](docs/VALIDATION.md)
- [Original engine reference](docs/LEGACY_ENGINE.md) — historical documentation;
  its old production/deployment claims are not certification of this platform.

All implementation and validation for this upgrade stayed local. No repository
push, package publication, cloud deployment or messages to other people were performed.
