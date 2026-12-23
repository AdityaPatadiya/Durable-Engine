# Attaching other applications

The engine and attached applications stay separate. Use the HTTP contract from
any language, the small Python client for a local producer outbox, or the Kafka
subscriber for IntelliFIM. Receivers still own their business rules.

## IntelliFIM

Repository inspected: sibling `../IntelliFIM`.

Existing contract: `data-plane/schemas/src/intellifim_schemas/`, canonical events
published to `events.normalized`, and optional correlation/scoring/threat topics.
The bridge reads Kafka. The optional review endpoints in events-store record
investigation outcomes and the Incident Management page displays them.
Security enforcement and scoring remain independent.

From Durable-Engine, using Python 3.12+ for IntelliFIM's schema package:

```bash
.venv/bin/python -m pip install -e '.[kafka]' -e ../IntelliFIM/data-plane/schemas
.venv/bin/durable-engine serve
# Another terminal, from this repo:
.venv/bin/durable-engine pipeline config/pipelines/intellifim.yaml
.venv/bin/durable-engine bridge-intellifim --validate-schema
```

The broker default is the existing host listener `127.0.0.1:9094`; set
`--bootstrap` if different. The dedicated group
`durable-engine-intellifim-v1` does not steal records from other consumer groups.
`--limit N` bounds a run. The bridge does not start IntelliFIM or Kafka. Start
IntelliFIM's normal infrastructure separately when you want live project data.

| Kafka topic | Stable identity | Ordering subject |
|---|---|---|
| `events.normalized` | `event_id` | `host_id` |
| `events.correlated` | `correlation_id` | `host_id` / triggering host |
| `events.scored` | `score_id` | `host_id` |
| `threat.scores` | `update_id` | `host_id` |

Repeat `--topic` to consume supported additional topics. The original JSON goes
under `data`; `format: raw` on a destination emits that payload itself. Its
CloudEvent source includes the topic, so unrelated event families do not collide.
Optional `--validate-schema` imports IntelliFIM's actual models rather than
maintaining a second, drifting canonical schema.

Manual commit is partition-specific and follows durable engine acceptance. A
crash between acceptance and commit replays the same event ID, and acceptance
is deduplicated. Invalid input, an engine rejection/unavailability, a failed
commit or invalid schema stops the bridge visibly with the failed offset still
uncommitted. Fix the problem and restart with the same group. Upstream loss in
other producers/consumers is outside this boundary. Topic retention must cover
the outage/restart window.

Set `DURABLE_ENGINE_TOKEN` and `DURABLE_ENGINE_INGRESS_SECRET` in the bridge
terminal if configured on the engine. An output Kafka topic must differ from
subscribed source topics to avoid a loop. Real validation used an isolated,
disposable broker, not IntelliFIM's project data or running security services.

See also `../IntelliFIM/integrations/durable-engine/README.md`.

## ProvenanceGuard

Repository inspected: sibling `../ProvenanceGuard`.

Existing boundary: the simulator publishes `sensor_data`, the simple product
agent publishes `alerts`, and blockchain recording reports feedback on `events`.
These are Redis Pub/Sub channels, which do not retain missed messages for an
offline subscriber. The attachment therefore hooks publication at the producer.

Files added/changed in that repo:

| Path | Change |
|---|---|
| `durable_attachment.py` | Optional lazy client/outbox attachment; disabled without engine URL |
| `simulator/main.py` | Persist the sensor packet before its normal Redis publish |
| `mas/agents/simple_agent.py` | Persist the outgoing alert before state-tracker/Redis publication |
| `blockchain/integration.py` | Persist reported blockchain feedback, including when Redis feedback is disabled |
| `integrations/durable-engine/README.md` | Setup and precise boundary |
| `.gitignore` | Ignore outbox storage |

The client package was also installed locally into the existing ProvenanceGuard
virtual environment. For another checkout or environment, from ProvenanceGuard:

```bash
venv/bin/python -m pip install -e ../Durable-Engine/clients/python
```

From Durable-Engine, start `serve` and install the supplied pipeline:

```bash
.venv/bin/durable-engine pipeline config/pipelines/provenanceguard.yaml
```

In the terminal where you normally start ProvenanceGuard:

```bash
export DURABLE_ENGINE_URL=http://127.0.0.1:8088
export DURABLE_ENGINE_PIPELINE=provenanceguard
# Optional, if required by the engine:
# export DURABLE_ENGINE_TOKEN=...
# export DURABLE_ENGINE_INGRESS_SECRET=...
```

Use ProvenanceGuard's normal simulator/agent commands. Do not invoke its
`run_all.py` merely to test the attachment: that launcher starts terminals and
uses system-service operations. No launcher or chain transactions were executed
for this upgrade. Live attachment tests call the actual alert producer method
with an isolated Redis connection and avoid starting agent loops or the chain.

The outbox defaults to
`../ProvenanceGuard/.durable-engine/outbox.sqlite3`. `DURABLE_ENGINE_OUTBOX`
selects another file. `DURABLE_ENGINE_PIPELINE` defaults to `provenanceguard`.
Each process can share a compatible local spool or use its own file. The target
engine URL/pipeline is bound to an outbox, preventing silent repointing. Keep
its database and any companion files across restarts.

The event source is `urn:provenanceguard`, subject is `pallet_id`, and event types
include `provenanceguard.sensor.updated`, `provenanceguard.alert.<type>` and
blockchain feedback types. An exact repeat of a packet/type has the same hashed
identity. `durable_attachment.status()` exposes pending/sent/failed counts and
background errors. Its initialized client also offers `failed()` and
`retry_failed(reason)` for permanent rejection recovery.

The guarantee begins when the producer hook's local commit returns. It does
not make Redis, the state tracker and a blockchain transaction one transaction.
A crash before a hook call, an unhooked producer or an offline existing Redis
subscriber can still lose work. Existing broad exception handlers can log hook
failures; disk errors are not converted into a fake durable acknowledgement.
Feedback containing a transaction hash is captured as reported; it is not an
independent finality check. Safety, rerouting and chain business logic remain
owned by ProvenanceGuard.

Do not forward the captured events back into the same source Redis channels;
that could create a feedback loop.

## Any HTTP receiver

Add another destination through Connections or a pipeline YAML:

```yaml
id: my-application
name: My application
destinations: []
```

A complete HTTP example (replace the URL with your service):

```yaml
id: my-application
name: My application
destinations:
  - name: service
    kind: http
    endpoint: http://127.0.0.1:9000/events
    format: raw
    idempotency: none
    rate_per_second: 20
    concurrency: 4
    timeout_seconds: 5
    max_attempts: 4
    required_fields: [order.id]
    mapping:
      order_id: order.id
      state: order.status
```

`format: raw` emits the mapped data object. `cloudevents` emits the envelope with
mapped data. The original JSON/Protobuf/XML/Avro/CQL-map formats are also
available. Requirements are checked against the incoming data before mapping.
`event_types` can restrict a destination to selected types; the acceptance
response lists exactly the matching destination jobs.

For a cooperating receiver, use `idempotency: key` or `receipt` only after it
implements the corresponding contract in [PLATFORM.md](PLATFORM.md). Outbound
HTTP always receives a stable idempotency key, but sending a header alone does
not make a receiver idempotent. The runnable order service and `orders.yaml`
show receipts and stale-version rejection end to end.

Bearer/signature secrets can be referenced as `token_env: MY_SERVICE_TOKEN` and
`signing_secret_env: MY_SERVICE_SECRET`. Configure actual values in the worker's
environment. Updating environment credentials does not change the immutable
payload bytes. HMAC verification for outbound receivers uses timestamp + `.` +
exact payload bytes, matching the engine's documented timestamp/signature headers.
Use HTTPS and receiver authentication when leaving the local host.

Kafka needs the `[kafka]` extra and a `topic`. gRPC uses the existing configurable
unary service/method and serialized bytes. RabbitMQ and database adapters need
the original optional drivers. The local validation covers HTTP, real gRPC,
Kafka and SQLite; it does not certify Cassandra, DynamoDB or RabbitMQ against
live infrastructure.

For a new specialized transport, implement the asynchronous Connector protocol
(`send` returning an explicit Outcome, and `close`) and wire it into a worker's
connector map, extending destination validation for a new kind. Persist bytes
before sending and preserve the uncertainty boundary. Do not wrap an arbitrary
side effect in a success result before its actual acknowledgement.

## Return approved decisions

The two review workflows are optional. The guided examples use a temporary database and simulated reviewers. Installing the manual examples writes to local receivers. Use the following setup for decisions that actually change a sibling application's records.

1. Choose a separate service token for each integration. Set it on the receiving service and the engine. Configure the base URL on the engine. Keep values in the environment and out of workflow fields. Use HTTPS across hosts.
2. Start or recreate the relevant services after setting their environment. The simplest local setup uses the engine on the host with `.venv/bin/durable-engine serve`. Keep the engine on loopback and enable workspace authentication when sharing access.
3. As administrator, open **Integration map → Connection setup** for the service. Enter the partner ID authorized to submit reports. Setup saves the review workflow, HTTP connection and subscription. It also creates a SQLite archive pipeline if needed. An enabled integration indicates configuration, not receiver health. Check the confirmation step on a real run.
4. Configure the source to use the matching pipeline below. Each accepted alert has a case. The assigned partner submits evidence, a reviewer validates it, and a manager approves the next action. Open the case to inspect the actual receipt. Rejection stops the action. A failed confirmation requires investigation before retry.

| Setting | IntelliFIM | ProvenanceGuard |
| --- | --- | --- |
| Engine base URL when both run on the host | `INTELLIFIM_REVIEW_URL=http://127.0.0.1:8400` | `PROVENANCEGUARD_REVIEW_URL=http://127.0.0.1:5000` |
| Shared service token | `INTELLIFIM_REVIEW_TOKEN` | `PROVENANCEGUARD_REVIEW_TOKEN` |
| Receiver | Rebuild IntelliFIM events-store and the admin console | Start `python dashboard/app.py` from ProvenanceGuard with the same Redis database as the agent |
| Input pipeline | `intellifim-review` | `provenanceguard-review` |
| Report | Host ID, analyst, findings and verdict | Pallet ID, inspector and hold or release decision |
| Confirmation | PostgreSQL investigation status in Incident Management | Redis pallet state and local inspections dashboard |
| Published after confirmation | `security.reviewed` | `shipment.reviewed` |

The dashboard compose file forwards these four variables. From Docker use a reachable service address. A container's loopback is its own. For IntelliFIM on the default Compose network, join the dashboard container to `intellifim-dataplane_bus` and use `http://events-store:8400`. For a host receiver, `host.docker.internal` is mapped to the Docker host gateway. Bind the receiver to a reachable private interface and restrict access. ProvenanceGuard defaults to loopback and accepts `REVIEW_BIND_HOST`. Its pallet listing is local only.

### IntelliFIM review

Start the bridge in the engine repository after installing the Kafka and schema dependencies described above. Use a dedicated consumer group when running the archive and review bridges concurrently. Check the group's starting offsets before using a populated topic.

```bash
.venv/bin/durable-engine bridge-intellifim --pipeline intellifim-review \
  --topic events.normalized --group durable-review-v1 --validate-schema
```

The receiver checks the archived event UUID and host before opening an investigation. The engine retries if archiving is delayed. A confirmed close must match the run and ticket. Closing an investigation records the verdict independently of any enforcement approval. Rejected reviews leave the investigation open.

### ProvenanceGuard review

Set `DURABLE_ENGINE_PIPELINE=provenanceguard-review` on the simple agent along with the engine URL and any engine credentials. Use a dedicated `DURABLE_ENGINE_OUTBOX` for new review traffic. The agent and dashboard share `PALLET_STATE_REDIS_URL` (default `redis://localhost:6379/1`). The receiver applies the decision only to the current alert and publishes on `inspection_decisions`. A later alert needs a new review. The decision records a hold or release in software. Physical movement and blockchain confirmation remain separate.

### Test the feedback paths

Use the sibling checkouts, Docker, the local SDK, Python 3.12 and IntelliFIM schemas. Install the receiver dependencies into a test environment.

```bash
.venv/bin/python -m pip install -e '.[test,kafka]' -e clients/python -e ../IntelliFIM/data-plane/schemas \
  redis flask asyncpg fastapi uvicorn 'python-jose[cryptography]' prometheus-fastapi-instrumentator
bash scripts/validate_feedback.sh
bash scripts/validate_live.sh
```

The feedback check runs the actual HTTP receivers against temporary PostgreSQL and Redis containers. It exercises the canonical event adapter, the pallet producer outbox, both reviews, the service credentials, duplicate delivery and conflicting requests. The other check runs the isolated Kafka, Redis and gRPC journeys. Neither uses existing project records.
