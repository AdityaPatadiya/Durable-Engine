// Use an empty disposable local dashboard. This exercise writes receipts and approves an invoice.
const assert = require("node:assert/strict");
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BUSINESS_URL;
assert(
  base && ["127.0.0.1", "localhost"].includes(new URL(base).hostname),
  "Set BUSINESS_URL to a clean loopback workspace",
);
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_BIN || "/usr/bin/google-chrome",
    args: ["--no-sandbox"],
  });
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1024 },
  });
  const errors = [];
  page.on("pageerror", (err) => errors.push(err.message));
  page.setDefaultTimeout(11000);
  const evidence = async (name) => {
    if (process.env.BUSINESS_EVIDENCE)
      await page.screenshot({
        path: process.env.BUSINESS_EVIDENCE + "/" + name + ".png",
      });
  };
  try {
    const api = async (path, data) => {
      const response = await page.request.fetch(base + "/v1/business/" + path, {
        method: data ? "POST" : "GET",
        data,
      });
      assert(response.ok(), await response.text());
      return response.json();
    };
    assert.equal((await api("status")).runs, 0);
    const order = {
      id: "PO-751",
      partner_id: "rivermill",
      currency: "INR",
      total: "1500.00",
      items: [
        { sku: "ROLL-4", quantity: 10, unit_price: "100.00" },
        { sku: "BOX-5", quantity: 1, unit_price: "500.00" },
      ],
    };
    await api("purchase-orders", order);
    await api("templates/supplier-invoice/install", {});
    const run = await api("runs", {
      workflow_id: "supplier-invoice",
      input: {
        reference: "V-456",
        po_number: order.id,
        partner_id: order.partner_id,
      },
      request_key: "review",
    });
    await api("goods-receipts", {
      id: "GRN-483",
      po_number: order.id,
      partner_id: order.partner_id,
      items: order.items.map(({ sku, quantity }) => ({ sku, quantity })),
    });
    await page.goto(base + "/#documents");
    await page.click("[data-issuers]");
    await page.waitForSelector("#issuer-form");
    await page.click("#business-dialog [data-close]");
    await page.click(
      '#page-documents [data-upload-case="' + run.case_id + '"]',
    );
    await page.waitForSelector("#document-request");
    await page.setInputFiles(
      "#document-file",
      require("node:path").resolve(
        __dirname,
        "../examples/payables/invoice-unfamiliar.txt",
      ),
    );
    await page.click("#document-upload-submit");
    await page.waitForSelector(".screening-review");
    await page.click("#ai-evidence summary");
    assert.equal(await page.locator("#ai-evidence tbody tr").count(), 6);
    assert.match(
      await page.innerText(".screening-review"),
      /Changed payment details/,
    );
    await evidence("document-intelligence");
    assert(await page.isDisabled("#approve-document"));
    await page.fill(
      "#document-review-note",
      "Training exercise. Confirmed payment instructions independently.",
    );
    await page.check("#risk-ack");
    assert(await page.isEnabled("#approve-document"));
    await page.click("#approve-document");
    await page.waitForSelector("#business-dialog[open]", { state: "hidden" });
    await page.selectOption("#ws-filter", "high_risk");
    await page.waitForSelector(
      "#page-documents tbody tr:visible .business-approved",
    );
    await evidence("screening-overview");
    await page.waitForFunction(
      async () =>
        (
          await (
            await fetch(
              "/v1/business/applications/local-accounts/records/invoices",
            )
          ).json()
        ).records.length === 1,
    );
    assert.equal((await api("runs/" + run.id)).steps[0].state, "completed");
    if (process.env.SIGNED_EXAMPLE) {
      const folder = process.env.SIGNED_EXAMPLE;
      const items = [
        { sku: "A", quantity: 4, unit_price: "20.00" },
        { sku: "B", quantity: 1, unit_price: "25.00" },
      ];
      await api("purchase-orders", {
        id: "PO1",
        partner_id: "acme",
        currency: "INR",
        total: "105.00",
        items,
      });
      await api("goods-receipts", {
        id: "GRN-002",
        po_number: "PO1",
        partner_id: "acme",
        items: items.map(({ sku, quantity }) => ({ sku, quantity })),
      });
      const second = await api("runs", {
        workflow_id: "supplier-invoice",
        input: { reference: "V-457", po_number: "PO1", partner_id: "acme" },
        request_key: "review-signed",
      });
      await page.click("[data-issuers]");
      await page.fill("#issuer-form [name=partner_id]", "acme");
      await page.fill(
        "#issuer-form [name=certificate_pem]",
        require("node:fs").readFileSync(folder + "/acme-public.pem", "ascii"),
      );
      await page.check("#issuer-form [name=require_signed]");
      await page.click("#issuer-form button[type=submit]");
      await page.waitForSelector("#business-dialog[open]", { state: "hidden" });
      assert.equal(
        (await api("document-issuers")).issuers[0].require_signed,
        true,
      );
      await page.reload();
      const uploadSigned = async (name) => {
        await page.click(
          '#page-documents [data-upload-case="' + second.case_id + '"]',
        );
        await page.setInputFiles("#document-file", folder + "/" + name);
        await page.click("#document-upload-submit");
        await page.waitForSelector(".screening-review");
      };
      await uploadSigned("acme-changed.pdf");
      await page.waitForSelector(".screening-review .business-invalid");
      assert(await page.isDisabled("#approve-document"));
      await page.fill(
        "#document-review-note",
        "Changed file. Please send the signed original.",
      );
      await page.click("#reject-document");
      await page.waitForSelector("#business-dialog[open]", { state: "hidden" });
      await uploadSigned("acme-signed.pdf");
      await page.waitForSelector(".screening-review .business-verified");
      assert(await page.isEnabled("#approve-document"));
      await page.click(".screening-review details summary");
      await evidence("signed-review");
      console.log(
        "Passed issuer setup, altered file rejection and signed replacement",
      );
    }
    assert.deepEqual(errors, []);
    console.log(
      "Passed AI extraction, screening, manager acknowledgement and registration",
    );
  } catch (err) {
    console.error(
      await page
        .locator("dialog[open]")
        .last()
        .innerText({ timeout: 500 })
        .catch(() => "closed"),
      errors,
    );
    await evidence("intelligence-error");
    throw err;
  } finally {
    await browser.close();
  }
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
