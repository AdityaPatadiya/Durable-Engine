# Durable integration platform

The platform adds a recoverable delivery boundary to the original fan-out
engine. An application publishes an event once, the engine records a job for
each selected destination, and operators can see which destinations acknowledged,
failed, or have an uncertain outcome. It reduces manual work tracing partial
failures and rerunning entire batches.

## Abstract

Durable Engine is an attachable event delivery and recovery platform for
applications that update several independent services. It accepts structured
events through an HTTP API, a producer-side disk outbox, streaming file imports,
or an independent Kafka subscriber. Event acceptance and per-destination jobs
commit atomically. Versioned configuration and frozen outbound bytes keep
retries reproducible. Workers coordinate through leases, fencing tokens,
persisted rate gates and optional per-entity ordering. A lost response is
represented explicitly when the receiver's effect cannot be established;
cooperating receivers can provide atomic receipts, and operators can record an
investigation before replaying. A local failure lab demonstrates process crashes,
lost acknowledgements and payload corruption using measured assertions.
Working IntelliFIM and ProvenanceGuard attachments demonstrate independent
security-event and supply-chain integrations.

This is a single-host engineering implementation with explicit boundaries. It
does not claim universal exactly-once effects, a measured uptime SLA, or global
novelty. Its project contribution is the combination of executable failure
experiments, visible uncertainty, immutable replay and working integrations.

## In everyday terms

Imagine IntelliFIM detects a changed file. You want to preserve the event and
notify another service. The archive succeeds, but the notification service is
down. The engine records these two outcomes separately and retries only the
unfinished destination. IntelliFIM keeps doing its own security work.

Now imagine a ProvenanceGuard sensor reports high temperature. Its existing
agents still process the Redis message. The optional attachment also persists
the producer's packet locally and forwards it to this engine. A new warehouse,
reporting or audit service can receive the event without changing the agent's
business logic every time a destination is added.

The difficult case is a service that applies a request, then loses the response.
Blindly retrying can create a duplicate. The engine retains an uncertain outcome
for an ordinary HTTP service. A receiver with an atomic receipt can prove the
specific delivery committed. The order-service example demonstrates that contract,
including protection against an older version overwriting a newer order.

The engine delivers events. Inventory rules, payment correctness, attack detection,
chain finality and website responses still belong to their owning applications.

## Architecture

```mermaid
flowchart LR
    App[Application] --> Outbox[Optional producer disk outbox]
    Outbox --> API[Versioned HTTP API]
    FIM[IntelliFIM Kafka topics] --> Bridge[Independent manual-commit consumer]
    Bridge --> API
    Files[Immutable CSV / JSONL snapshot] --> Journal
    API --> Journal[(Acceptance journal)]
    Journal --> Workers[Leased delivery workers]
    Workers --> DB[(Local SQLite receiver)]
    Workers --> HTTP[HTTP service / atomic receipts]
    Workers --> Other[Kafka / gRPC / legacy adapters]
    Journal --> UI[Delivery ledger / recovery / failure lab]
```

The API server embeds eight worker slots by default. `serve --no-worker` accepts
and persists events without running workers; `worker --data-dir ...` attaches
other processes on the **same host**. Worker slots are globally bounded per
process, and destination concurrency/rate gates are shared in the journal.
Fair claiming prefers destinations with fewer active deliveries. This is not a
distributed consensus protocol or a multi-host database.

### Storage and invariants

| Table | Responsibility |
|---|---|
| `pipelines` | Immutable revisions; current revision is the highest |
| `events` | Canonical envelope, content hash, source/event identity and acceptance sequence |
| `deliveries` | Frozen bytes, destination snapshot, hash, state, lease and replay counters |
| `attempts` | Append-only attempt numbers and observed outcomes |
| `gates` | Shared destination rate slots and Retry-After cooldowns |
| `audit` | Transactional transition log with a local hash chain |
| `file_offsets` | Per-content import progress committed with acceptance |
| `workers` | Recent worker heartbeats |

1. `202` means the event and every matching destination job committed. It does
   not mean the destinations or a business transaction completed.
2. Identity is `(pipeline, source, event ID)`. Identical resubmission returns the
   original acceptance; different content under that identity returns `409`.
3. All destination transformations/validation succeed before any acceptance
   insert. A bad mapping rolls back the event, jobs and import checkpoint.
4. Revisions affect new events. Retries/replays use the old destination snapshot
   and original serialized bytes, not the latest configuration.
5. Claims and lease recovery run in short database transactions. Network calls
   run outside those transactions. Only the matching, unexpired fencing token
   can complete a delivery.
6. `sending` commits before the external call. An expired lease after that point
   is conservatively ambiguous for destinations without a repeat-safe contract.
7. With `ordered: true`, an earlier unfinished delivery blocks later deliveries
   for the same pipeline/destination/subject. Other subjects can continue. The
   ordering is **engine acceptance order**, not event timestamps or cross-topic
   Kafka order. An empty subject is one shared ordering key.
8. HTTP `Idempotency-Key` and `X-Delivery-ID` remain stable across attempts and
   manual replay. Creating a new event ID intentionally creates new deliveries.
9. Evidence that an earlier attempt may have applied persists across later
   connection failures and retry-budget exhaustion. Exhausting attempts cannot
   turn an unresolved effect into a known rejection. Explicit receiver evidence
   or a successful acknowledgement resolves that ambiguity.

### State machine

```mermaid
stateDiagram-v2
    [*] --> pending: acceptance commits
    pending --> inflight: claim and fencing token
    retry --> inflight: scheduled claim
    inflight --> succeeded: destination acknowledgement or valid receipt
    inflight --> retry: retryable, repeat-safe failure
    inflight --> failed: rejected or attempt budget exhausted
    inflight --> uncertain: effect may have happened
    failed --> pending: operator replay with reason
    uncertain --> pending: explicit duplicate-risk replay or verified not-applied assertion
    uncertain --> succeeded: verified-completion operator assertion
```

A failed or uncertain ordered delivery deliberately blocks its subject until
resolved. There is no automatic skip that could silently reorder events.
A successful delivery cannot be replayed through the replay endpoint. Operator
resolution is stored as `level: operator_assertion`; it is distinguishable from
a machine-verified receiver receipt.

## Delivery contracts

| Destination | What success means | Recovery after send/crash |
|---|---|---|
| SQLite | Effect row and receipt committed in a separate local database | Stable delivery ID deduplicates effects |
| Mock | Deterministic simulation accepted | Safe retry; not a real external effect |
| HTTP / `none` | A 2xx acknowledgement | Lost response, ambiguous 5xx or send-time crash becomes uncertain |
| HTTP / `key` | A 2xx acknowledgement under the receiver's declared atomic dedup contract | Same key is safe to retry only if the receiver implements that contract |
| HTTP / `receipt` | Matching committed receipt for this delivery ID and payload hash | Look up the receipt before resending on later attempts |
| Kafka | Broker acknowledged the produce operation | A new producer after crash cannot guarantee the previous effect; uncertainty is retained |
| gRPC / RabbitMQ / legacy database | Existing live adapter reported acknowledgement | Ambiguous failure is retained as uncertain |

A response such as HTTP 2xx does not prove a payment, shipment or entire workflow
finished. A 4xx rejection becomes failed; retrying it after a fix assumes the
receiver rolls back rejected operations. A 429 is retryable and respects the
shared Retry-After cooldown; the receiver must reject before applying effects.
Connection establishment failures are retryable. There are no automatic HTTP
redirects or environment proxy inheritance in the worker/client. Replies are
bounded to 64 KiB in the worker and 128 KiB in the client.

For receipts, the receiver must atomically commit **both the business effect and
its idempotency record**, retain records across restarts, reject key/hash
conflicts, and return:

```json
{"delivery_id":"<X-Delivery-ID>","payload_hash":"<X-Payload-SHA256>","status":"committed"}
```

`receipt_url` must include `{delivery_id}`. It returns that object for a committed
operation or `404` for an absent record. HTTP success bodies and lookup receipts
must refer to the exact delivery ID and bytes. A receipt written before an
independent external side effect is insufficient. See the runnable
[order receiver](../examples/order_service.py), whose effect is a SQLite order
projection; it does not claim to make an external payment atomic.

## Limits and operations

Event envelopes are at most 1 MiB, with JSON-object data and nesting up to 32
levels. Mapping expansion is limited to 1 MiB and serialized legacy outputs to
2 MiB. There are at most 16 destinations per pipeline and 500 deliveries per
API page. The default backlog bound is 100,000 unfinished/failed/uncertain jobs;
acceptance over the bound returns `503` before committing. The SDK outbox has its
own default 100,000 unsent/failed-entry bound and retains up to 1,000 sent entries.
Completed engine events and audit entries currently remain on disk indefinitely.
Monitor disk use; retention, compaction and remote archival are future work.

SQLite uses `synchronous=FULL`. It uses WAL on runtimes with known upstream
WAL-reset fixes: 3.51.3+, 3.44.6+ within the 3.44 series, and 3.50.7+ within the
3.50 series. Older versions conservatively use DELETE/rollback mode, including
version strings that might contain an unidentifiable distribution backport.
The status endpoint reports the actual version and mode. The initial mode
choice is persisted: a newer runtime does
not promote an existing rollback journal while an older worker may be using it.
An unpatched runtime refuses an existing WAL workspace; use compatible runtimes
for all workers, and stop all users before any deliberate mode conversion.
Store databases on a local filesystem. Do not share the journal across network filesystems or hosts.
The guarantee depends on SQLite, the filesystem and storage honoring sync calls;
physical disk loss and power interruption have not been certified.

Journal schema v2 persists unresolved effects across attempts. Opening a v1
journal migrates it without changing frozen payloads and records a migration
audit entry. Interrupted/retrying old sends are conservatively marked ambiguous;
old failed non-mock sends may become uncertain. Stop old workers before upgrading
and do not reopen a migrated workspace with an older binary.

Stop producers/workers before moving/restoring workspace storage. Preserve the
journal, any WAL/SHM files and receiver database together. Use SQLite's backup
API for live database snapshots, rather than copying only an open main file.
An engine snapshot and an external receiver snapshot are independent; restoring
older receiver dedup records can permit duplicate effects. Test restore procedures
with the actual receivers before relying on backups.

`GET /v1/health` returns `503` when there is no worker heartbeat in the last 15
seconds or storage cannot be queried. Heartbeats indicate recent worker activity,
not downstream availability. `GET /v1/metrics` exports delivery counts by state,
recent worker count and oldest pending age. Valid version-00 W3C `traceparent`
values propagate to HTTP destinations independently of the payload format;
OpenTelemetry spans are not exported by this implementation.

Set `DURABLE_ENGINE_TOKEN` for bearer protection of `/v1/*` and the old `/api/*`
(except public readiness). `serve` requires it for non-loopback binding. For
signed event ingress, set `DURABLE_ENGINE_INGRESS_SECRET`; SDK and IntelliFIM
bridge sign timestamp + `.` + exact body bytes with HMAC-SHA256 and a 300-second
freshness window. This is the project's documented signature contract, not a
claim of compatibility with a vendor webhook signature format. Outbound HTTP
supports bearer/signing secret **environment-name references** per destination.
Secrets themselves are not saved in pipeline configuration.

This is a trusted local workspace. Configuring a destination intentionally permits
network access to it. It is not a tenant-isolated hosted service: there is no
RBAC, tenant separation, destination allow-list, encrypted payload store,
multi-region replication or independent audit anchoring.

## Failure lab and verification

`durable-engine lab` creates isolated storage and measured JSON evidence:

- A subprocess exits with code 86 after a real SQLite receiver commit and before
  journal completion. Recovery produces one receiver row across two attempts.
- A local HTTP receiver commits, then closes the transport before replying.
  Ordinary delivery remains uncertain; receipt mode reconciles to success.
- A lab payload is deliberately altered; verification reports the hash mismatch.
- The recovered crash journal passes its consistency check.

Only the **isolated lab lease expiry clock** is advanced to avoid waiting thirty
seconds. The worker process really terminates and the receiver really commits.
No clock acceleration or fault switch is enabled for normal workers. Lab crash
injection requires both a private marker file and the lab environment flag.

`durable-engine verify` checks a consistent database snapshot: SQLite integrity,
foreign keys, local audit-chain links, event hashes, payload hashes, pipeline
revision hashes and destination snapshots. It detects inconsistent changes and
corruption, not an attacker rewriting the complete database and chain or removing
an unanchored tail. The dashboard separates active-journal verification from
intentional corruption in experiment copies.

## Original engine compatibility

`durable-engine` without a subcommand and `dlq-replay` retain the original
in-memory/file fan-out behavior and existing configuration. The dashboard's
**File fan-out demo** still exercises the original transforms, queues, retries,
circuit breakers and JSONL DLQ. These paths do not acquire the new durable
acceptance guarantees. Use `serve`, `/v1`, `ingest-file` and the new client for
persistent delivery. Existing Helm/Kubernetes/ECR templates are retained but
were not deployed or certified for the new single-host journal model.
