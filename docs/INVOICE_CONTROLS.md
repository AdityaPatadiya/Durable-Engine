# Invoice controls

Open the [Verification center](http://127.0.0.1:8088/#documents). The **Invoice checks** card summarizes pending invoices, missing goods, suspected duplicates and invoices ready for review among the 200 most recent uploads. The invoice approval transaction checks the full stored history, including records outside that list.

## Try a correction and two deliveries

Use a disposable workspace for this exercise. It creates an order, records goods and registers a test invoice. For a separate workspace on port 8099, run the following command from the project root and open [the test dashboard](http://127.0.0.1:8099/#documents).

```bash
DURABLE_ENGINE_EXAMPLES=0 .venv/bin/durable-engine serve --port 8099 --data-dir "$(mktemp -d)"
```

1. Choose **Purchase orders → Create purchase order**. Use order `PO-751`, supplier `rivermill` and currency `INR`. Enter the two lines below. The total should be ₹1,500.
2. Install **Supplier invoice exchange** under Templates. Run the workflow with the saved order and reference `V-456`. In the Verification center, find the open request and select **Upload**.
3. Upload [invoice-original.json](../examples/payables/invoice-original.json). Its total of ₹1,600 disagrees with the lines. Enter a review note and reject it.
4. Use the same request to upload [invoice-corrected.json](../examples/payables/invoice-corrected.json). Open **Version history**. The total changed to ₹1,500. You can compare any two submissions in this history and download the originals.
5. Close history and select **Goods receipts**. Record the first delivery as `GRN-483`. Check the outstanding quantity. An invoice that matches the purchase order is still blocked while six rolls are missing.
6. Record `GRN-484` using the second delivery column. Close the receipt window. Both lines should match. The invoice still requires a reviewer.
7. For a duplicate test, close the review without approving. Upload the corrected file again on the same request. Inspect the duplicate warning and open the earlier invoice. Add a note and approve the earlier matching copy. The extra submission becomes **superseded** and remains in history.
8. Inspect **Applications → Local Accounts → invoices** and the business case. One approved document should produce one local registration. An external payment processor would need its own payment and reconciliation controls.

| SKU | Ordered | Unit price | Accepted on GRN-483 | Accepted on GRN-484 |
| --- | ---: | ---: | ---: | ---: |
| ROLL-4 | 10 | 100.00 | 4 | 6 |
| BOX-5 | 1 | 500.00 | 1 | 0 |

## Rules and boundaries

- Each order is billed once, for all its lines. Deliveries can arrive in parts. Partial invoicing, credit notes, tax adjustments and payment execution are outside this flow.
- The warehouse records accepted quantities. A supplier's delivery receipt alone cannot establish what the warehouse accepted. Unknown SKUs, repeated SKU lines, negative quantities and over-receipt are rejected. Enter zero for an undelivered item in the form or omit it in the API.
- Operators, managers and administrators can record receipts. Managers and administrators can void an incorrect receipt with a reason before invoice approval. The original receipt remains visible. Record the correction under a new number. A billed order is locked.
- The server rechecks the supplier, currency, totals, unit prices, quantities, receipts and duplicate status in the approval transaction. For the same supplier, an identical file or the same invoice number triggers a duplicate warning. Numbers are normalized for Unicode, whitespace and letter case. Punctuation is preserved. The oldest pending copy takes precedence. Reject an incorrect copy to allow a replacement. An approved order cannot be billed again by changing the invoice number.
- Version history groups uploads by partner, case and request. Unrequested invoices use the case, partner, order and normalized invoice number. Comparison uses extracted values, with invoice lines aligned by SKU. A checksum identifies identical files. The separate reviewer edit view shows field corrections at decision time. Older reviewed documents may have only retained fields, which the UI labels.
- New workspaces with examples enabled include a fictional warehouse receipt for the starter order. Upgrades never create receiving evidence for existing orders. Existing approvals are preserved and included in duplicate checks.
- The checks apply to the built-in invoice profile. Independent custom API calls and external financial systems have their own controls. The local example records an invoice in accounts and sends no funds.

## Connect a warehouse

The [OpenAPI contract](http://127.0.0.1:8088/v1/openapi.json) describes these routes under `/v1/business`. Use an authorized workspace identity when authentication is enabled.

| Method and path | Purpose |
| --- | --- |
| `POST /goods-receipts` | Record one delivery. Repeating an identical ID and body returns the saved result without double-counting. Conflicting reuse returns HTTP 409. |
| `GET /goods-receipts?po_number=PO-751` | Read accepted and outstanding quantities, receipt history and billing status. |
| `POST /goods-receipts/{id}/void` | Supply a JSON object with a nonempty `reason`. |
| `GET /documents/{id}/versions?baseline={earlier_id}` | Compare uploads and view reviewer edits. Omitting the baseline selects the preceding upload. |
| `POST /documents/{id}/validate` | Submit `fields` to check changes without approving. Review results include `three_way` and `duplicates` when applicable. |

The local Python client supports receipt entry and history comparison.

```python
from durable_engine_client import Client

engine = Client("http://127.0.0.1:8099")
result = engine.record_goods_receipt({
    "id": "GRN-483",
    "po_number": "PO-751",
    "partner_id": "rivermill",
    "items": [{"sku": "ROLL-4", "quantity": 4}, {"sku": "BOX-5", "quantity": 1}],
})
print(engine.goods_receipts("PO-751")["items"])
# engine.compare_documents(current_document_id, earlier_document_id)
```

Use **Event routing** to subscribe to `goods.received` and `goods.receipt_voided`. Existing document and invoice approval events continue to work.

## Reproduce the checks

Run `.venv/bin/pytest --no-cov -q tests/integration/test_payables.py`. The browser exercise requires a clean test dashboard with an embedded worker, Playwright and Chrome. Set `BUSINESS_URL=http://127.0.0.1:8099` and run `node scripts/validate_payables.cjs`. Set `PLAYWRIGHT_MODULE` if Playwright is installed outside the current Node module path.
