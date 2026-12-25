# Invoice exchange

Administrators can open **[Verification center](http://127.0.0.1:8088/#documents) → Invoice exchange**. Approved invoices appear here regardless of whether they arrived through the partner portal, a dashboard upload or email. The supplier workflow still registers its local accounting record. An administrator separately previews and confirms any external posting.

## Try it without ERP credentials

Use a disposable workspace because the example creates a purchase order and approves an invoice. The browser test exercises the same steps with Chrome and Playwright.

```bash
DURABLE_ENGINE_EXAMPLES=0 .venv/bin/durable-engine serve --port 8099 --data-dir "$(mktemp -d)"
# In another terminal, against the fresh workspace
BUSINESS_URL=http://127.0.0.1:8099 node scripts/validate_exchange.cjs
```

To walk through it manually, open a separate fresh [test workspace](http://127.0.0.1:8099/#documents).

1. Create purchase order `PO-751` for `rivermill` in INR. Enter 10 units of `ROLL-4` at ₹100 each and 1 unit of `BOX-5` at ₹500.
2. Install the **Supplier invoice exchange** template, start a run using the order and reference `V-456`, then record all quantities under **Goods receipts**.
3. Upload [rivermill.edi](../examples/payables/rivermill.edi) against the open request. Confirm invoice `RM-207`, total ₹1,500, two lines and the three-way match. Enter a note and approve.
4. Open **Invoice exchange**. Select the invoice, enter a buyer identifier such as `buyer01` and choose **Preview EDI**. Download and inspect the message.
5. Switch to SAP, Tally or Zoho to preview each payload. For the offline walkthrough use `C100` for the SAP vendor, `Rivermill` and `Purchases` for Tally ledgers, or `123` and `456` for Zoho IDs. These are fictional values. Editing the mapping invalidates the preview.

## Supported EDI profile

This implementation supports a strict subset of [UN/EDIFACT INVOIC D.96A](https://service.unece.org/trade/untdid/d96a/trmd/invoic_d.htm). Use a single original invoice per ASCII file with extension `.edi` or `.edifact` up to 64 KiB. The sample shows the required segment order and qualifiers.

- The UNB sender and recipient must match the SU and BY party identifiers. The submitting partner must match the invoice supplier. Use the partner's workspace ID as the supplier identifier.
- Include the invoice number, issue date, order reference, currency, supplier article identifiers, positive whole quantities, prices with up to two decimal places and an invoice amount equal to the line sum.
- Use the default service characters. The parser checks message counts and references. Unsupported structures and malformed messages fail import. Normal approval, duplicate screening, signature requirements and receipt checks still apply. A signed-PDF-only supplier cannot use unsigned EDI to bypass that policy.
- Export reconstructs an interchange from reviewed fields. The administrator supplies the buyer identifier and, when missing, the invoice date. The source file remains available separately. This profile excludes tax breakdowns, allowances, additional charges, multi-message batches and transport protocols such as AS2. Supply a missing required GSTIN from independently reviewed evidence or request a suitable original.

## Configure an ERP

Start with a test company. Copy the ERP entries from [.env.partner-services.example](../.env.partner-services.example) into a private `.env.partner-services` file. Keep it out of version control. Preserve any existing account overlay and other environment settings when restarting the dashboard.

```bash
docker compose --env-file .env.partner-services -f docker-compose.dashboard.yml up -d dashboard
```

| Destination | Environment variables | Mapping |
| --- | --- | --- |
| [SAP Business One Service Layer](https://help.sap.com/doc/056f69366b5345a386bb8149f1700c19/10.0/en-US/Service%20Layer%20API%20Reference.html) | DURABLE_SAP_URL ending in /b1s/v2, DURABLE_SAP_COMPANY, DURABLE_SAP_USER, DURABLE_SAP_PASSWORD, DURABLE_SAP_CURRENCY | Login and create a PurchaseInvoices document. Enter CardCode and optionally a common TaxCode. SKUs must already exist as ItemCodes. |
| [TallyPrime XML](https://help.tallysolutions.com/sample-xml/) | DURABLE_TALLY_URL, DURABLE_TALLY_COMPANY, DURABLE_TALLY_CURRENCY | Enter the supplier and purchase ledger names. The purchase voucher credits the supplier and debits the purchase ledger. It does not create stock movements. |
| [Zoho Books bills](https://www.zoho.com/books/api/v3/bills/) | DURABLE_ZOHO_ORG, DURABLE_ZOHO_TOKEN, DURABLE_ZOHO_CURRENCY, optional DURABLE_ZOHO_URL | Enter numeric vendor and expense account IDs. The default origin is https://www.zohoapis.in. Set the correct regional origin and renew expired OAuth access tokens on the server. |

Use the three-letter currency of the target ledger or vendor. Confirm that the configured currency and any destination tax defaults agree with the reviewed invoice. This version assumes existing master records and has no tax calculation or currency conversion. A configured connection means the required settings are present. Authentication and acceptance are checked on delivery. Use HTTPS for SAP and Zoho. Restrict Tally's HTTP listener to a trusted local network.

## Delivery history and recovery

The preview includes a digest of the approved document ID, destination and payload. Sending rechecks the digest and reserves the posting in SQLite before the network request. One confirmed or unresolved posting blocks a second send for that invoice across all three ERPs. Downloads are separate. Importing downloaded files manually outside the engine can create duplicates.

A provider receipt records **sent** in the delivery history and case timeline. Explicit rejections permit a corrected submission. For **uncertain** outcomes or an interrupted attempt still marked **sending** after five minutes, check the external accounting system before recording the receipt or evidence of absence. Only confirmed absence permits another attempt. External systems can still accept a request when the client loses its response.

## API and Python client

The administrator endpoints use the prefix `/v1/business/invoice-exchange`. The [local OpenAPI document](http://127.0.0.1:8088/v1/openapi.json) includes request schemas.

| Route | Client method |
| --- | --- |
| GET /invoice-exchange | invoice_exchange() |
| POST /invoice-exchange/{document_id}/preview | preview_export(document_id, mapping) |
| POST /invoice-exchange/{document_id}/send | send_export(document_id, mapping, digest=preview["digest"]) |
| POST /invoice-exchange/{attempt_id}/reconcile | reconcile_export(attempt_id, posted=..., evidence=...) |

Use `provider` (edifact, sap, tally or zoho), `party`, optional `account` and optional `invoice_date` in the mapping. A send requires the digest from the preview. EDI is download-only. Run `.venv/bin/pytest --no-cov tests/integration/test_invoice_exchange.py` for the protocol tests. The tests simulate ERP responses locally. Validate your company settings in a sandbox before any production posting.
