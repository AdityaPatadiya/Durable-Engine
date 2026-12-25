# Email intake, decision notifications and GST checks

Open **[Verification center](http://127.0.0.1:8088/#documents) → Email & GST** as an administrator. Partner settings are stored in the workspace journal. Server credentials come from environment variables. The dashboard only displays whether each connection is configured and what happened during checks.

## Try the entire document flow without external accounts

Use a clean disposable workspace. The following command assumes the project is installed in the local virtual environment. It disables external connections for this process.

```bash
DURABLE_IMAP_HOST= DURABLE_SMTP_HOST= DURABLE_GST_TOKEN= DURABLE_ENGINE_EXAMPLES=0 \
  .venv/bin/durable-engine serve --port 8099 --data-dir "$(mktemp -d)"
```

1. Open [Verification center on the test dashboard](http://127.0.0.1:8099/#documents) and select **Purchase orders → Create purchase order**. Use `PO-751`, partner `rivermill` and currency INR. Enter 10 units of `ROLL-4` at ₹100 and 1 unit of `BOX-5` at ₹500.
2. Install the **Supplier invoice exchange** template, start it with reference `V-456` and the order above, and wait for the open document request. Under **Goods receipts**, record the full quantities.
3. In **Email & GST**, enter partner `rivermill` and email `billing@rivermill.example`. Enable both email options. Leave the required GSTIN blank for this first test. Save settings.
4. Import [rivermill.eml](../examples/payables/rivermill.eml). The subject contains `[PO: PO-751]`. The attached invoice goes through the same extraction, archive, risk and three-way checks as a portal upload. The fictional GSTIN shows **format only**. This checks the identifier locally and makes no external request.
5. Add a review note and approve or reject. Open **Email & GST → Decision emails**. The decision is queued because SMTP is off. Import the identical message again to open the existing document.
6. To test an enforced registration, use a fresh request before approving. Edit the supplier and enter the sample value `27ABCDE1234F1Z0` in the disposable offline workspace. With no provider configured, the required verification blocks approval. Clear the setting after testing. Never submit fictional identifiers to the live provider.

The [browser test](../scripts/validate_partner_services.cjs) automates this walkthrough on a **fresh, empty** test dashboard with Playwright and Chrome installed.

```bash
BUSINESS_URL=http://127.0.0.1:8099 node scripts/validate_partner_services.cjs
.venv/bin/pytest --no-cov tests/integration/test_partner_services.py
```

The integration tests exchange real protocol messages with temporary loopback TLS servers. ClearTax responses are simulated. The tests require no external accounts.

## Connect real services

Copy [.env.partner-services.example](../.env.partner-services.example) to `.env.partner-services` on the host. Restrict file access. The local credential file is excluded from Git and the Docker build context. Configure only the services you intend to use. Review any queued test notifications and disable unwanted supplier routes **before** enabling SMTP. The worker automatically processes eligible pending messages on startup.

```bash
cp -n .env.partner-services.example .env.partner-services
chmod 600 .env.partner-services
# Fill in the file locally before starting the configured dashboard.
docker compose --env-file .env.partner-services -f docker-compose.dashboard.yml up -d --build dashboard
```

If you already use a Compose account overlay or environment file, retain those options. In a split deployment pass the same provider settings to the API and business worker. Use authenticated workspace accounts before sharing the dashboard. The default local operator has administrator access.

### Incoming mail

- Use a dedicated filtered mailbox. Configure `DURABLE_IMAP_HOST`, `DURABLE_IMAP_USER` and `DURABLE_IMAP_PASSWORD`. IMAP uses implicit TLS. The default port is 993 and the default folder is INBOX. Use an app password if the provider supports one. OAuth-only mailboxes need a separate authentication adapter.
- Set up partner routes before connecting the inbox. The first read includes existing mail, starting from the earliest available UID. Each check reads up to ten messages. The worker checks once a minute and administrators can use **Check inbox**. It requests read-only access and leaves messages in place. The cursor is scoped to the account, folder and mailbox UID validity.
- Match one enabled sender and one open request for that partner. Include exactly one subject tag such as `[PO: PO-751]`, `[Ref: PALLET_001]` or `[Request: request-id]`. Copy a request tag from the panel if multiple requests share a reference. The attachment must have a filename and be a PDF, JPG, PNG, text, CSV, JSON or [EDIFACT invoice](INVOICE_EXCHANGE.md) file. Limits are 15 MiB per message and 10 MiB for one decoded attachment.
- **Held** records show the reason. Correct the route and reimport the original email, or request a corrected email if the attachment or subject was wrong. The engine stores the attached file for accepted documents and records message metadata. It does not archive the full mailbox. Reimporting exactly the same bytes cannot create a second document. Separate resends still go through invoice duplicate detection.
- A sender address is a routing hint. Use mailbox authentication and filtering upstream, human review and, where necessary, [mandatory signed PDFs](DOCUMENT_SCREENING.md) to establish trust.

### Outgoing decisions

Set `DURABLE_SMTP_HOST`, `DURABLE_SMTP_USER`, `DURABLE_SMTP_PASSWORD` and `DURABLE_SMTP_FROM`. Use `DURABLE_SMTP_SECURITY=starttls` with port 587 or `tls` with port 465. Both use certificate validation. These settings use username/password authentication.

Notifications are opt-in for each partner. A document approval or rejection creates one queue record in the same SQLite transaction as the decision, regardless of the upload channel. The recipient is the configured supplier address. The message includes the decision, document ID and reference and excludes the internal review note and attachments. There is no automatic reply to an email's Reply-To header.

**Sent** means SMTP acceptance. A temporary connection failure gets up to three initial attempts. A failure after sending begins can leave an **uncertain** result. Check delivery logs before explicitly retrying it, since a retry may send a second copy. Changing the recipient or disabling notifications cancels unsent queued and failed messages for that route. Messages already in flight may complete.

### GST registration

Set `DURABLE_GST_ENTITY` to your ClearTax taxable entity ID and `DURABLE_GST_TOKEN` to the corresponding API token. Independently establish the supplier's GSTIN and save it on the partner. Use **Check GST** to refresh the provider record. Only the configured GSTIN is queried using the [ClearTax taxpayer profile endpoint](https://docs.cleartax.in/cleartax-docs/gst-api-1/gst-api-reference/taxpayer-information). The invoice itself stays local. The [GST portal](https://tutorial.gst.gov.in/userguide/taxpayersdashboard/Search_Taxpayer_manual.htm) also supports manual taxpayer searches.

- Invoices support `supplier_gstin` or the alias `gstin` in JSON and CSV, and labels such as `Supplier GSTIN: ...` in text. Reviewers can correct extraction errors against the original file.
- The local validator supports standard PAN-based GSTINs. A supplied malformed number or bad check digit blocks approval. With no required GSTIN the identifier is optional, and a valid format is labeled **format only**.
- A required GSTIN must match the partner's configured identifier and an active external record. The engine checks on intake, revalidation and approval, reusing records for up to 24 hours. Unavailable results are cached for one minute. Reviewers see the returned legal name and check time. Missing, stale, mismatched, inactive or unavailable required records block approval. Administrators can force a fresh check.
- Registration status does not establish the correctness of invoice tax amounts, GST filing, input tax credit eligibility or an e-invoice registration number.

## Administrator API

Use the prefix `/v1/business/partner-services`. All routes require an administrator in an authenticated workspace. The corresponding methods are in the standalone Python client.

| Method and suffix | Purpose | Python client |
| --- | --- | --- |
| GET | Settings, connection status and most recent 50 incoming and outgoing records | `partner_services()` |
| POST | Save the full partner record with partner_id, email, receive_email, send_decisions, gstin and version. Start at version 0 and supply the latest revision when editing. | `save_partner_services(settings)` |
| POST /import | Raw message bytes with Content-Type message/rfc822 | `import_email(raw)` |
| POST /check | Poll IMAP now | `check_mailbox()` |
| POST /gst | Refresh the configured GSTIN for partner_id | `check_supplier_gst(partner_id)` |
| POST /mail/{id}/retry | Retry a failed delivery. For uncertain delivery explicitly confirm accept_duplicate. | `retry_decision_email(job_id)` |
