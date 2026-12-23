# Document screening

Open **[Verification center](http://127.0.0.1:8088/#documents)**. The screening card counts AI-assisted documents, verified PDFs, high-risk submissions and signature blocks across the most recent 200 uploads, including reviewed files. Use the status filter under **Received documents** to find each group. Click **Review** or **Inspect** to see the evidence.

## Try the features locally

Use a disposable workspace for the walkthrough. Run the following from the repository root with the project installed. The Docker dashboard already contains the model. A Python installation needs the model installation command once.

```bash
.venv/bin/python -m durable_engine.business.invoice_ai --install
DURABLE_ENGINE_EXAMPLES=0 .venv/bin/durable-engine serve --port 8099 --data-dir "$(mktemp -d)"
```

Open [the disposable dashboard](http://127.0.0.1:8099/#documents) and install **Supplier invoice exchange** under **Templates**.

### Unfamiliar invoice and payment warning

1. Create the order for `rivermill` and run the workflow for `PO-751` as described in the [receiving walkthrough](INVOICE_CONTROLS.md). Use a fresh request with no earlier invoice. Record all ten rolls and one box under **Goods receipts**.
2. Upload [invoice-unfamiliar.txt](../examples/payables/invoice-unfamiliar.txt) on the request. Open **Local AI** to compare the source labels, suggested fields and values. The supplier puts quantity before material code and includes a description between code and price.
3. Check the two rows and the ₹1,500 total against the original. The example asks to use a new bank account. Even with a full three-way match, this triggers a high-risk review.
4. Test rejection or have a manager or administrator acknowledge the training scenario and write a review note. In a real review, verify changed details using a previously known contact before proceeding. Inspect the case timeline and the resulting registration in **Applications → Local Accounts**.

### Signed original and changed copy

In a second terminal, generate fictional files with a fresh seven-day test certificate. The generator prints a temporary directory. It writes only a public certificate and two PDFs. The signing key stays in memory.

```bash
.venv/bin/python examples/payables/create_signed_example.py
```

1. In the disposable workspace create order `PO1` for partner `acme` in INR. Enter 4 units of SKU `A` at ₹20 and 1 unit of `B` at ₹25. Record both quantities under **Goods receipts**.
2. Start the supplier invoice workflow for that order with a new reference. Go to **Verification center → Trusted issuers**. Enter partner ID `acme`, paste the contents of `acme-public.pem`, leave trust enabled, and check **Require a signed PDF**. Save.
3. Upload `acme-changed.pdf`. The invoice number changed after signing. Approval is blocked. Reject it with a note and upload `acme-signed.pdf` on the same request. Look for **Verified** and expand **Signer details**.
4. To test withdrawal of trust before approval, close review and disable the certificate through **Trusted issuers → Edit**. Reopen review. Re-enable it to restore trust. Replacing a certificate also rechecks pending submissions against the new policy.

Never register a training certificate for a real supplier. Obtain a supplier's public signing certificate independently and confirm its fingerprint through a trusted channel. Never submit a private key.

## What each check establishes

- **Local extraction** uses rules first. For incomplete invoice text, [MiniLM](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2) compares English labels and table headings to field examples. The CPU model reads text from PDF extraction, OCR or text files. The installer pins artifact hashes. Inference stays local. JSON and CSV use structured extraction. The original file remains available for review. Similarity measures wording, and even a strong match can select the wrong value. Unreadable scans, ambiguous columns and unfamiliar languages may need manual entry. The model never supplies missing values from the order.
- **Risk screening** adds points for signals and caps the score at 100. It checks repeated files across partners, existing duplicate matches, supplier mismatch, inconsistent totals, payment-change wording, changed labeled bank or IBAN details, similar invoice numbers and unusual totals. History-based checks use up to 20 recent approved invoices for that supplier. Amount outliers require at least three prior same-currency totals and exceed three times their median. These rules can miss fraud and can also flag legitimate changes. The score measures review priority, not fraud probability.
- **Approval** at 70 points or more requires a manager or administrator, an explicit acknowledgement and a note. Acknowledgement cannot override a failed signature policy, missing receipt, duplicate or other validation error. The server checks the archived file hash and recomputes the controls when approving. Rejection remains available. Historical decisions retain their review-time evidence.
- **Signature verification** uses [pyHanko](https://docs.pyhanko.eu/en/latest/api-docs/pyhanko.sign.validation.html) offline. A verified result requires one valid PDF signature covering the entire uploaded file, a currently valid signer certificate and an exact match with the partner's active SHA-256 certificate fingerprint. The signature covers the file only. Human edits to extracted fields remain separate. This does not establish legal identity, check external revocation lists, validate public CA chains or prove the invoice is genuine. Disable compromised certificates promptly. Unsigned files remain allowed by default and are marked unverified. Requiring a signed PDF affects every document profile for that partner, including non-PDF uploads. Multiple signatures and unsupported or unreadable signed PDFs require replacement.

## Integrations and tests

The API prefix is `/v1/business`. Partners cannot configure trust or read internal screening details.

| Endpoint | Use |
| --- | --- |
| GET /document-issuers | Inspect current supplier policies and fingerprints |
| POST /document-issuers | Administrator saves partner_id, certificate_pem, enabled, require_signed and version. Use version 0 for a new partner. Omit the certificate to retain the current one when editing. |
| GET /documents/{id} | Inspect validation.ai, validation.risk and validation.authenticity |
| POST /documents/{id}/validate | Send edited fields for rechecking. Use this for pending PDFs uploaded before screening was installed. |
| POST /documents/{id}/review | Supply fields, decision, version, note and risk_acknowledged when required |

The Python client provides `document_issuers`, `save_document_issuer`, `check_document` and `review_document`. Run the browser check with Playwright and Chrome against an empty disposable workspace. It creates orders, approves an invoice and registers a test certificate.

```bash
.venv/bin/pytest --no-cov tests/integration/test_payables.py
SIGNED_EXAMPLE="$(.venv/bin/python examples/payables/create_signed_example.py)" \
BUSINESS_URL=http://127.0.0.1:8099 node scripts/validate_intelligence.cjs
```
