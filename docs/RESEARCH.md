# Research decisions

Primary technical sources consulted on 2026-12-02. These sources inform the
implementation; they do not certify this project or establish global novelty.

| Source | Engineering implication | Implementation |
|---|---|---|
| [CloudEvents 1.0.2 specification](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md) | Event identity and a portable structured envelope must be explicit. | A restricted JSON-object CloudEvents contract; source/event ID deduplication within a pipeline. |
| [Apache Kafka delivery semantics](https://kafka.apache.org/42/design/design/) | Offset commits and external side effects are separate boundaries. | IntelliFIM bridge commits after durable acceptance; source replay reuses stable event identities. Kafka producer idempotence is not described as end-to-end exactly-once. |
| [aiokafka manual commits](https://aiokafka.readthedocs.io/en/stable/consumer.html#manual-vs-automatic-committing) | A processed partition's next offset must be committed explicitly. | The bridge commits only `{TopicPartition: processed_offset + 1}`, not all prefetched partitions. Real two-partition and rejected-acceptance tests verify this. |
| [Redis Pub/Sub semantics](https://redis.io/docs/latest/develop/pubsub/#delivery-semantics) | Disconnected subscribers can miss messages; a subscriber-only adapter cannot repair that gap. | ProvenanceGuard publishes into a producer-side persistent outbox before its existing Redis publication. The guarantee begins at that local commit. |
| [SQLite WAL](https://www.sqlite.org/wal.html) and [synchronous pragma](https://www.sqlite.org/pragma.html#pragma_synchronous) | Transactions and sync settings matter; WAL is for processes on the same host. | Short journal transactions, FULL synchronization, leased work, no network calls inside journal transactions, explicit single-host scope. |
| [SQLite WAL-reset defect and fixed versions](https://www.sqlite.org/wal.html#the_wal_reset_bug) | Concurrent WAL access on affected versions has a rare corruption race. | Known fixed runtimes use WAL; older/unknown-backport version strings use rollback journal mode. Both engine and independent SDK implement and test the guard. |
| [Python SQLite backup API](https://docs.python.org/3/library/sqlite3.html#sqlite3.Connection.backup) | A live main database file alone is not a sufficient snapshot of WAL state. | Operations documentation calls for SQLite snapshots or coordinated shutdown/move, and distinguishes engine and external receiver restore boundaries. |
| [W3C Trace Context](https://www.w3.org/TR/trace-context/) | Trace identifiers have a standard representation and must reject zero IDs. | Validated version-00 traceparent propagates to HTTP destinations. This is context propagation, not a claim of exported tracing spans. |

## Project-specific choices

The receipt protocol is deliberately narrow and documented in this repository:
a receiver atomically records a business effect and its delivery ID/payload hash,
then returns a matching committed receipt. A generic external REST endpoint cannot
be assumed to implement that protocol. The worker consequently distinguishes
ordinary acknowledgements, cooperating receipts and uncertain outcomes.

The local hash chain is useful for diagnosing inconsistent changes and corruption.
It is not anchored externally, so full-database rewriting or tail removal is
outside its proof. Adding a hash chain does not turn this into blockchain finality
or independently verified forensic evidence.

Leases and fencing protect journal completion. They cannot stop an already-running
remote operation from finishing after a worker's lease expires. Receiver-side
idempotency or explicit uncertainty remains necessary.

The failure lab validates observed local process/network failures. It accelerates
only isolated lease expiry after a real child process exits. It does not measure
multi-region availability, disaster recovery, physical power loss or an SLA.

Further additions should be driven by a tested invariant: durable source offsets,
receiver dedup retention, bounded backlog, recovery after side effects, or operator
explanation. Adding transports without specifying those boundaries would enlarge
the surface area without establishing stronger correctness.


## Business workspace additions (2026-12-03)

| Primary source | Decision implemented |
|---|---|
| [JSON Schema object validation](https://json-schema.org/understanding-json-schema/reference/object) | Validate workflow inputs and approval corrections against the run's saved schema; reject invalid schemas during configuration. |
| [pypdf text extraction](https://pypdf.readthedocs.io/en/stable/user/extract-text.html) | Distinguish PDF text from scans; extract in a resource-bounded process; use optional local OCR and retain manual review. |
| [Tesseract command-line usage](https://tesseract-ocr.github.io/tessdoc/Command-Line-Usage.html) | Use local image OCR in Docker; a missing tool or failed extraction produces reviewable missing fields. |
| [GitHub REST issue creation](https://docs.github.com/en/rest/issues/issues#create-an-issue) | Map investigation title/body to the issue endpoint and normalize its returned issue number/URL. No assumed receiver deduplication. |
| [HTTP conditional requests, RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html#name-if-match) | Define an explicit version-checking records adapter for synchronization; reject concurrent edits instead of overwriting them blindly. |

These sources establish protocol and extraction behavior, not uniqueness or a
claim of production readiness. Local examples, external HTTP contracts and the
limits of field-owner synchronization are documented separately in
[the business workspace guide](BUSINESS_WORKSPACE.md).
