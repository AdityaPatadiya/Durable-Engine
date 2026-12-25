# From an alert to an approved decision

The dashboard, workflow scheduler and delivery workers share the SQLite journal. A workflow decides **what to do**. An application action or fan-out creates **jobs for the delivery worker**. Documents and approvals pause the workflow. Each case links the inputs, decisions, runs, events and delivery attempts.

## See the complete path

Open [Engine overview](http://127.0.0.1:8088/#engine) as an administrator (switch on **Settings → Show engine console** to see it in the sidebar). Select **Shipment inspection** or **Security investigation**. Each demonstration starts a private journal, runs the scheduler and delivery workers, uploads a sample report and simulates the reviewers. Select a step to read its result. The latest example remains available through `GET /v1/business/tour` until the next example or server restart. Example records never enter the main workspace.

| Dashboard page | What to look for |
| --- | --- |
| Home | Invoices to review, approvals waiting, problems caught before payment and recent invoices. |
| Engine overview | Workspace totals and recent engine activity. The 24-hour chart counts terminal delivery states by last update time. |
| All activity | Switch between workflows, sync runs, file batches and deliveries. Open an item to inspect it. |
| Workflows | Open a run for a connected graph with live step states. Select a block to read its output. |
| Integration map | Select a workflow, pipeline or synchronization. Inspect steps and see which applications use each connection. [Set up live feedback](INTEGRATIONS.md#return-approved-decisions) here. |
| Invoices | View outstanding requests and required fields. Filter uploads, correct a report, check it again and record the decision. |
| Event explorer | Search by event type, contents, case or run. Inspect parent events, child events, triggered workflows and delivery receipts. Retry failed routes after correcting their configuration. |
| File fan-out → Overview | Run a sample or upload a file. Filter the explorer by source `file-fanout` and search for `file.record` to follow a row. |

## Try the two examples manually

Start the dashboard with `docker compose -f docker-compose.dashboard.yml up -d --build`. Open [Event routing](http://127.0.0.1:8088/#routing) as an administrator and select **Install local examples**. This adds two workflows and four local pipelines. It leaves existing workflow definitions in place. Use a fresh workspace for these examples if you have already customized those IDs or have broad subscriptions.

| Test | Shipment inspection | Incident investigation |
| --- | --- | --- |
| Import file | [alerts.jsonl](../examples/review/alerts.jsonl) | [security.jsonl](../examples/review/security.jsonl) |
| Pipeline | `demo-sensors` | `demo-security` |
| Event type | `provenanceguard.alert.temperature` | `intellifim.events.normalized` |
| Case | `PALLET_001` | `HOST_001` |
| Partner upload | [inspection.json](../examples/review/inspection.json) | [investigation.json](../examples/review/investigation.json) |
| After manager approval | Record a hold or release in Local Logistics | Publish the reviewed verdict with the local ticket ID |
| Delivery receipts | Warehouse, carrier, customer, ProvenanceGuard feedback | Compliance, security team, IntelliFIM feedback |

1. In **Event routing → Import file**, choose the pipeline, type the event type and select **jsonl**. Upload the input file from the table. Alternatively, start the corresponding workflow manually with its prefilled values to skip ingestion.
2. In **Orders**, open the case. The security flow has already created a ticket. Both flows wait for a document.
3. Open the [supplier portal](http://127.0.0.1:8088/partner). In local admin preview, choose **demo-partner**, find the matching request and upload the report from the table. A signed-in partner sees only their own requests.
4. In **Invoices**, open **Review**. Change the reference to a different ID and select **Check document** to see a mismatch. Restore the matching value, validate, add a review note and approve. A rejected upload leaves the request open for a replacement.
5. In **Approvals**, check the decision and approve with a note. Rejecting this proposal stops its dependent actions.
6. Open the case to inspect its timeline, events, destination attempts and receipts. Under **Applications → Local Logistics**, look in **pallets** for the held pallet. To exercise release, start a new manual run for that pallet, change the inspection decision to `release` and repeat the reviews.

These are simulated business scenarios. The examples store records locally and deliver to local SQLite receivers. No external carrier, security provider or sibling application is updated by the example destinations. A receipt confirms the corresponding receiver operation only.

## Attach an event source or destination

Use [the existing producer integrations](INTEGRATIONS.md) for Kafka or ProvenanceGuard. In **Event routing → New subscription**, select the incoming pipeline, event pattern, and a workflow or delivery pipeline. Choose **internal** for events produced inside the workspace. The filter and mapping fields accept JSON.

For example, an IntelliFIM source with no partner field can use a subscription to `demo-investigation` with this mapping, assuming the reviewer is authorized for that partner. Use an ingress pipeline without another native workflow assigning a different partner to the same case.

```json
{"host_id":"{{data.host_id}}","partner_id":"demo-partner","event_id":"{{data.event_id}}"}
```

For approved invoices use pattern `invoice.approved` and map `{{data.fields.invoice_number}}` or `{{data.fields.total}}`. For reviewed decisions use `shipment.reviewed` or `security.reviewed`. Configure real delivery destinations in **Connections**, then select that pipeline in a subscription or a fan-out block. Avoid configuring both paths for the same intended effect.

| Builder block | Behavior |
| --- | --- |
| Event trigger | Starts on matching pipeline events or internal event patterns. A manual start remains possible. |
| Transform fields | Bind inputs and convert them to strings, integers, numbers, booleans or JSON, or change text case and whitespace. |
| Publish event | Enqueues matching subscriptions with the event. Completion means it was recorded. |
| Fan out to pipeline | Waits for all selected destinations. Results are keyed by destination. Retrying the step resends only failed or uncertain legs. |
| Join results | Collects dependency outputs by step ID after each completes or skips. |
| Wait | Stores a deadline. The scheduler resumes after the deadline even across restarts. |
| Wait for callback | Checks the account, JSON Schema and deadline, then passes the response downstream. |
| Run child workflow | Starts a child in the same case and returns its run ID and step outputs after completion. Inspect the child run to resolve a failed child step. |
| Verify fields | Validates bound fields against a profile and optional reference. Invalid data stops dependent actions. |
| Compensating action | Runs a configured reversal for a completed action when the selected dependency fails or is rejected. An uncertain outcome requires reconciliation first. |

The original condition, approval, application action, partner document and prepare-values blocks remain available. In a reservation flow, configure compensation to call `stock.release` with `reservation_id` bound to `{{steps.reserve.reservation_id}}` if shipment creation fails. Compensation is another operation with its own outcome. Once queued, the failed step is protected from replay. The run retains its failure for inspection.

## Document checks

Requests retain a snapshot of their verification profile. Uploaded files are reviewed by a person. Verification checks extracted values and configured rules. It does not prove authorship or detect forged originals.

| Profile | Required evidence |
| --- | --- |
| Invoice | Matching supplier, purchase order, line totals and accepted goods for every SKU. See [Invoice controls](INVOICE_CONTROLS.md). |
| Purchase order | Stored order ID, partner ID, currency, items and total matching the original order |
| Delivery receipt | Shipment ID, recipient and received_at |
| Inspection report | Pallet ID, inspector and a decision of hold or release |
| Investigation report | Host ID, analyst, findings and verdict of confirmed, false_positive or inconclusive |

Use JSON for nested structures. Flat reports can also use a single CSV row or labeled text, such as `Pallet ID: PALLET_001`. PDF and image extraction depend on the layout and installed OCR tools. Reviewers can correct extracted fields. Custom profiles use inline JSON Schema, a reference field and optional typed conditions such as `[{"path":"fields.quantity","op":"gt","value":0}]`.

## Callbacks and recovery

The `callback.scheduled` event includes the run ID, step, deadline and relative callback path. Submit an object to `POST /v1/business/runs/{id}/steps/{step}/callback`, or use `Client.submit_callback(run_id, step_id, data)` in the Python client. An identical repeated response is accepted as a duplicate. A different response after completion or a late response returns HTTP 409.

With authentication enabled, set the callback block's account to an ID configured in `DURABLE_ENGINE_ACCOUNTS` with role `callback` and a separate token environment reference. This role can submit only to assigned callbacks. Administrators can submit from the run dialog. Without a workspace token, the local dashboard grants administrator access. Keep that mode on loopback.

Events and matching subscription entries are saved in the originating transaction. Each target is dispatched independently. The target definition in effect at dispatch supplies the workflow or pipeline configuration. An event routes once per target, with repeated targets on a causal path blocked and a depth limit of 16. Under **Event routing**, inspect the latest 100 events and retry failed routes after addressing the cause. For an already dispatched job use **Delivery ledger**. Verify the receiver before forcing a replay of an uncertain delivery.

For files larger than the 1 MiB dashboard import limit, use the streaming CLI. CSV and fixed-width fields are strings. JSONL preserves types. A checkpoint is saved per accepted row. Reusing the same pipeline and file content with a different interpretation can cause identity conflicts.

```bash
.venv/bin/durable-engine ingest-file items.txt --pipeline local-demo \
  --format fixed_width --columns sku:12,quantity:4 --event-type stock.import
```

See [the architecture diagram](full-project-architecture.mmd) and [the OpenAPI contract](http://127.0.0.1:8088/v1/openapi.json). The separate file dashboard stages uploads of up to 2 MiB and 25,000 records in SQLite. Rows enter the shared delivery ledger through the managed `file-fanout` pipeline. Its mock destinations exercise JSON, Protobuf, XML and Avro serialization. Stopping a batch prevents further intake and drains accepted rows. Restarting the worker resumes unfinished batches. Old summaries remain readable. For configured external destinations use **Event routing → Import file**. The original standalone `--config` CLI retains its in-memory dispatchers.

## Reproduce the checks

Run `.venv/bin/pytest --no-cov -q tests/integration/test_unified_execution.py` for end-to-end tests using temporary databases. Run `scripts/validate_live.sh` with the optional dependencies for isolated Kafka, Redis, gRPC and producer checks. The browser journey in `scripts/validate_routing.cjs` requires Playwright, Chrome and an isolated, empty workspace set by `BUSINESS_URL`. It creates definitions and runs.


Use `scripts/validate_workspace.cjs` against an empty test workspace to check both guided examples, a manual report correction, activity, event traces and mobile layouts. Set `BUSINESS_URL` and install Playwright or point `PLAYWRIGHT_MODULE` at it. See [feedback validation](INTEGRATIONS.md#test-the-feedback-paths) for the live receiver tests.
