# Business automation workspace

The engine can now coordinate a business process across applications. A source
starts a workflow; rules choose its path; action results feed dependent steps;
people approve proposals or documents; a business case collects the history.
Everything runs locally in the same dashboard container by default.

For the shared delivery ledger, event subscriptions, verification profiles,
callbacks and example investigations, see [Unified execution](UNIFIED_EXECUTION.md).

## Start and try the original eight features

```bash
# Host: Python 3.11 or newer
python -m venv .venv
.venv/bin/pip install -e '.[test]'
.venv/bin/durable-engine serve

# Or Docker, with PDF and image OCR included
docker compose -f docker-compose.dashboard.yml up --build -d
```

Open <http://127.0.0.1:8088>. **Templates** contains four workflow recipes and one
synchronization recipe. Installing a recipe saves a revision and lets you select
compatible application connections. Reinstalling a recipe updates that workflow;
use a different workflow ID in the builder to keep a separate variant.

| Feature | Try it in the dashboard | Actual behavior |
|---|---|---|
| Conditional routing | Install **Order approval and fulfillment**; run once with amount 1,000 and once with 75,000. | The `amount > 50000` rule determines manager review. A second condition chooses fulfillment or an out-of-stock investigation ticket. Delivery destinations can also have payload conditions. |
| Multi-step workflows | Inspect the order run and expand its step results. | Stock check → reservation → shipment → notification. Shipment receives the reservation ID returned by the warehouse step. Independent ready steps may run concurrently. |
| Business approval inbox | Open the high-value order in **Approval inbox**; edit its address, add a note, approve or reject. | Only configured input fields can change. Approval releases dependent actions; rejection stops that run's remaining actions. Decisions retain actor, note and reviewed version. |
| Visual workflow builder | Open a workflow's builder; add blocks, choose dependencies, drag positions, edit conditions and input bindings; save. | Connected SVG edges reflect the same dependency graph the runner executes. Forms define workflow inputs, branch rules, application actions, reviewer fields and document requests. Cycles and invalid result dependencies are rejected. |
| Business case dashboard | Open the order's case, or search its reference in **Business cases**. | One reference groups workflow runs, accepted source-event data, application results, partner documents, approvals and operator notes. Categories distinguish orders, shipments and incidents. |
| Partner document exchange | Run **Supplier invoice exchange**. Download the sample invoice, then upload it at `/partner`. Review it under **Verification center**. | Extracts PDF/text/CSV/JSON/image fields; checks supplier, currency, total, SKU quantities and prices against a purchase order and warehouse receipts, flags duplicates and compares versions, always waits for a human before registering the invoice in accounts. |
| Two-way synchronization | Install **Two-way stock and catalog sync**. Preview, apply, then choose a value for the product-name difference. | Warehouse quantity updates storefront stock; storefront price updates warehouse price. Manual fields create review differences. Writes check record versions; a later equal snapshot produces no writes. |
| Connectors and templates | Open **Applications**, add an HTTP connection, configure paths or select GitHub, then choose it during template setup. | Persistent local warehouse/storefront/ticketing/logistics/accounts/notification examples; HTTP profiles, generic versioned records, webhooks and GitHub issue creation. Secrets are environment references. |

### Using your own workflows and records

The dashboard reads and installs templates from the SQLite `templates` table.
On first initialization, the server imports the five starters from
`src/durable_engine/business/templates.json`. Installed workflows and sync rules
have independent revisions in `definitions`. Changing the packaged file does
not update an initialized workspace.

- **Save a template.** Save a workflow in the builder. As an administrator, open
  **Templates → Save workflow as template**, select a saved revision and enter a
  new name and ID. The copy retains steps, application references and input
  defaults. Review those defaults before sharing. The copy starts manually to
  prevent two workflows from handling the same event. Configure a trigger in
  the builder if needed. Subsequent edits to the original leave the template intact.
- **Use a product.** In **Applications → Local Warehouse → Open records**, add
  an inventory record using your product SKU. In the order workflow, choose the
  product and quantity. The form suggests an editable amount from its warehouse
  price. External warehouse connections take input directly from the form or event.
- **Use a purchase order.** In **Verification center → Purchase orders**, create a
  purchase order with its partner ID and line items. In **Supplier invoice exchange**,
  select that order and verify the reference and supplier before starting.
  The partner portal lets administrators switch between partner inboxes. A
  partner account remains restricted to its own ID.

The library API uses `GET /v1/business/templates` to list templates and
`POST /v1/business/templates/{id}/install` to install one. Administrators can
save a new template using `POST /v1/business/templates` with a body like

```json
{"workflow_id":"order-fulfillment","revision":1,"id":"trade-orders","name":"Trade orders"}
```

The revision must match the latest saved workflow. An existing template or
workflow ID returns a conflict.

### Optional example data

By default, `examples.json` supplies five fictional warehouse and storefront
products and one purchase order. The scanner has intentional quantity, price
and name differences for the sync walkthrough. Upgrades keep existing records.
The initializer skips these examples if it finds additional local products,
purchase orders beyond the original demo, or an HTTP connector. Examples
are loaded once. Changing the flag later does not delete records.

To start an empty business dataset with the starter templates and local
connectors, choose an unused directory. With Docker, set the same environment
variable before first startup of a fresh workspace.

```bash
DURABLE_ENGINE_EXAMPLES=0 .venv/bin/durable-engine serve --port 8098 --data-dir output/business-clean
```

### An invoice walkthrough

See [Invoice controls](INVOICE_CONTROLS.md) for receipt entry, duplicate checks
and a version comparison exercise. Fresh example workspaces include a fictional
receipt. On an upgraded workspace, record the quantities actually received in
**Verification center → Goods receipts** before approving an invoice.

1. Install **Supplier invoice exchange** and run it with the supplied example:
   `reference=AP-26-08417`, `partner_id=supplier-a`, `po_number=PO-AMD-260841`.
2. The document step creates an open partner request. Open `/partner` (the local
   administrator can preview supplier-a) and download the example invoice.
3. Upload that PDF to the request. The document appears as `needs_review`.
4. Under **Verification center**, open the invoice, compare its original text and
   extracted values, and correct fields if needed. **Check three-way match** reruns
   validation without approving anything.
5. Add a review note and choose **Approve and release**. A mismatching invoice
   cannot be approved. Rejecting leaves the request open for a replacement.
6. Open the case: its reviewed document, accounts registration and recorded
   notification are linked to the same process.

The seeded purchase order is immutable. Create another purchase order through the
purchase-order form before requesting an invoice with different amounts or items.
The fictional Aravalli Tracking Supplies order contains one scanner at INR 22,200
and four stands at INR 700 each, totaling INR 25,000. The downloadable example
uses this starter order only. Use an actual supplier document for your own orders.

## Attach another application

No sibling repository is imported by this feature. Another program can use HTTP
or the independent Python client. Existing IntelliFIM and ProvenanceGuard event
bridges remain compatible.

```bash
pip install ./clients/python
```

```python
from durable_engine_client import Client

engine = Client('http://127.0.0.1:8088')  # token=... for authenticated workspaces
run = engine.start_workflow(
    'order-fulfillment',
    {'order_id': 'ORDER-42', 'sku': 'BC-2D-4500', 'quantity': 2,
     'amount': 75000, 'customer': 'customer@example.test', 'address': 'Warehouse B'},
    request_key='order-42-fulfillment-v1',
)
print(engine.workflow_run(run['id']))
engine.add_case_note(run['case_id'], 'Customer confirmed the destination')
print(engine.business_case(run['case_id']))
```

Retry a start with the same request key and identical input to get the same run.
A reused key with different input is rejected. A returned start response means
accepted work; it does not mean fulfillment has finished.

To start from source events, configure the workflow's source pipeline/event types
in the builder. Accepted matching events enqueue the run in the source acceptance
transaction. Publish through `/v1/pipelines/{pipeline}/events` or the client's
`publish()` method. Workflow `input` is the event's `data`; bindings may also read
`event`, `steps.<id>` and `case`. Trigger filtering uses `event` and `input`.
Destination routing conditions use `event` and `data`.

The security-investigation recipe listens to `intellifim` / `intellifim.events.normalized`;
the shipment-change recipe listens to the `provenanceguard` alert pipeline. Install
those pipelines using the existing integration guide before publishing. These
recipes use canonical event fields (`event_id`, `host_id` or `pallet_id`). Existing
producer bridges provide those fields; arbitrary raw vendor events need mapping.

A workflow step's inputs can contain `{{input.sku}}` or
`{{steps.reserve.reservation_id}}`. A full reference preserves its JSON type;
references embedded in a message become text. A step must depend directly or
transitively on any earlier result it references. There is no code evaluation.

### HTTP application contract

Choose **External HTTP service** in **Applications**. Profiles supply action names
and suggested input/result fields. A default action calls
`POST <base_url>/actions/<operation>`, sends the resolved inputs as JSON and passes
its JSON response to subsequent steps. For example:

```text
POST /actions/stock.reserve
Idempotency-Key: <stable action identity>
Content-Type: application/json

{"sku":"BC-2D-4500","quantity":2,"order_id":"ORDER-42"}

200 OK
{"reservation_id":"RSV-42","status":"reserved"}
```

Use **HTTP action paths** to override a profile action for an existing API, or add
a custom action name, method and relative path. `{order_id}` path placeholders
come from that step's inputs and are URL-encoded. Bind named input fields in the
builder. A generic service's response fields are available through result-path
bindings; choose an entire earlier result or enter a full `{{steps.id.field}}`
reference as an input value when the field is not in the profile hints.

Credentials are environment variable names such as `WAREHOUSE_API_TOKEN`, never
literal credentials saved in a workflow. The worker resolves those names when it
calls the application. Optional HMAC headers sign `timestamp + '.' + exact body`
using SHA-256. HTTP calls do not follow redirects. Responses are bounded to
256 KiB, step requests to 1 MiB, and configured timeouts to 30 seconds.

Select **Receiver deduplicates Idempotency-Key** only when the receiver really
implements that contract. Default business HTTP profiles expect it. Custom actions
and webhooks default to no deduplication contract; unknown outcomes then require
inspection. GitHub issue creation also uses this conservative setting. Workflow
approval does not add a transaction spanning the external services.

**GitHub:** select that connector, use `https://api.github.com`, set owner/repo and
a worker token environment reference with permission to create issues. The
investigation template maps its title/description to GitHub's issue title/body and
normalizes number/HTML URL into `ticket_id`/`url`. No external issue is created by
installation or the local tests.

### Two-way records contract

The sync profiles expect:

```text
GET /collections/products
200 {"records":[{"id":"BC-2D-4500","version":1,"data":{"sku":"BC-2D-4500","stock":20}}]}

PUT /collections/products/BC-2D-4500
If-Match: "1"
Idempotency-Key: <stable change identity>
{"collection":"products","id":"BC-2D-4500","expected_version":1,
 "data":{"sku":"BC-2D-4500","stock":100}}

200 {"record":{"id":"BC-2D-4500","version":2,"data":{"sku":"BC-2D-4500","stock":100}}}
```

Version zero means create only if absent; return 409/412 for a version conflict.
The receiver must atomically compare version, update the record, and record the
idempotency key/result. Local application adapters implement that transaction.
Use an adapter when a vendor API has a different contract; configuring a URL does
not make arbitrary APIs implement versioned records.

Synchronization compares a selected collection by identity, maps fields, and
copies owned values in both directions. A record present on one side can bootstrap
its counterpart. Equal values create no changes, preventing ordinary write-back
loops. Manual differences require a reviewed choice; source values are checked
again before resolution. It does not infer deletions, sync every vendor object,
or provide a transactional snapshot across two external applications. Collections
must contain fewer than 1,000 records; paginate in an adapter before expanding this
contract for larger datasets. Scheduling supports intervals of at least 10 seconds.

## Accounts and supplier isolation

Without a token, a loopback workspace is a trusted local administrator demo.
For separate reviewers and partners, set:

```bash
export DURABLE_ENGINE_TOKEN='<workspace-admin-token>'
export MANAGER_ACCESS_TOKEN='<different-manager-token>'
export SUPPLIER_A_ACCESS_TOKEN='<different-supplier-token>'
export DURABLE_ENGINE_ACCOUNTS='[
  {"id":"operations-manager","name":"Operations manager","role":"manager","token_env":"MANAGER_ACCESS_TOKEN"},
  {"id":"supplier-a-user","name":"Supplier A","role":"partner","partner_id":"supplier-a","token_env":"SUPPLIER_A_ACCESS_TOKEN"}
]'
.venv/bin/durable-engine serve
```

Roles: administrator configures applications/workflows/synchronizations; managers
and operators start workflows, add notes and handle their assigned proposals;
internal reviewers can review documents and synchronization differences; viewers
read internal business information. These are workspace roles, not tenant accounts.
A partner token can use only its portal APIs and own supplier ID. Supplying another
partner ID in a query/upload cannot change the token's scope. Partners cannot read
internal cases, approve documents, or read/download another supplier's documents.
The separate `/partner` page accepts the partner token.

For Docker accounts, copy `.env.business.example` to `.env.business`, fill tokens,
and add `-f docker-compose.business-accounts.yml` to the compose command. That
optional overlay passes the environment file to the worker container; it is ignored
by Git. It is unnecessary for the default single-user local demo.

## Execution and limits

Workflow definitions, connection snapshots, results, approvals, cases, records,
previews and decisions persist in the workspace journal. New revisions affect
future runs. A waiting run keeps its original step/connection snapshots and input
schema; a new connection setting does not silently redirect an already-reviewed
request. The original delivery ledger and failure lab remain available.

`serve --no-worker` accepts work separately. Run
`durable-engine worker --data-dir output/dashboard/platform` against the same
journal to process deliveries, workflows and scheduled sync. `worker --drain`
finishes actionable runs and leaves human/document waits for a later decision.

Documents: max 10 MiB each and 100 MiB per workspace; PDF extraction up to 20 pages;
OCR up to three scanned PDF pages. Extraction runs in a bounded subprocess with
memory/CPU/wall-time limits. Docker includes Tesseract and Poppler. For host OCR,
install `tesseract-ocr` and `poppler-utils`; without them scans require manual field
entry. This is deterministic field extraction and matching for the documented
invoice shape and configured report profiles. Unrecognized layouts
remain reviewable and never auto-approve. Text invoice line items use
`SKU | quantity | unit_price`; CSV uses the invoice fields plus one row per SKU.

The local application examples persist real records but **notifications are
recorded locally**, shipments are local instructions, and invoice registration is
a local accounts record. Configure real HTTP services to create real-world effects.
There is no invented high-availability SLA, multi-region deployment, vendor
certification, automatic compensation or production tenancy implied by these
features. Review [platform boundaries](PLATFORM.md) for the underlying engine.

## Validation

```bash
.venv/bin/pytest --no-cov
.venv/bin/ruff check src/ tests/ clients/python/src/
.venv/bin/mypy src/ clients/python/src --ignore-missing-imports --python-version 3.12
# Against an isolated serve process on port 8098; requires Playwright and Chrome:
PLAYWRIGHT_MODULE=/path/to/node_modules/playwright node scripts/validate_business.cjs
```

The browser script creates data; use a separate data directory. It covers builder
creation/save, approval editing, dependent fulfillment, case notes/search, partner
PDF upload, invoice matching/review, sync preview/apply/manual resolution and a
mobile viewport. `/v1/openapi.json` describes the business routes and models.
