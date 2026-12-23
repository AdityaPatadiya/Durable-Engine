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
    await page.goto(base + "/#documents");
    const upload = async (name, total) => {
      await page.click(
        '#page-documents [data-upload-case="' + run.case_id + '"]',
      );
      await page.waitForSelector("#document-request");
      const fields = {
        invoice_number: "RM-207",
        po_number: order.id,
        supplier_id: order.partner_id,
        currency: "INR",
        items: order.items,
        total,
      };
      await page.setInputFiles("#document-file", {
        name,
        mimeType: "application/json",
        buffer: Buffer.from(JSON.stringify(fields)),
      });
      await page.click("#document-upload-submit");
      await page.waitForSelector("#ap-match-panel .ap-match");
    };
    await upload("invoice.json", "1600.00");
    assert(await page.isDisabled("#approve-document"));
    await page.fill(
      "#document-review-note",
      "Please correct the invoice total.",
    );
    await page.click("#reject-document");
    await page.waitForSelector("#business-dialog[open]", { state: "hidden" });
    await upload("corrected.json", "1500.00");
    await page.click("#business-dialog .ap-history");
    await page.waitForSelector("#ap-versions .ap-before");
    assert.equal(await page.innerText("#ap-versions .ap-before"), "1600.00");
    assert.equal(await page.innerText("#ap-versions .ap-after"), "1500.00");
    await evidence("version-comparison");
    await page.click("#versions-dialog [data-close]");
    await page.click("#ap-match-panel [data-receive]");
    const receipt = async (id, a, b) => {
      await page.fill("#receipt-form [name=receipt]", id);
      await page.fill("[data-received='0']", String(a));
      if (b) await page.fill("[data-received='1']", String(b));
      await page.click("#receipt-form button[type=submit]");
      await page
        .locator(".ap-receipt strong")
        .filter({ hasText: id })
        .waitFor();
    };
    await receipt("GRN-482", 3, 1);
    await evidence("receiving");
    await page.click(".ap-receipt summary");
    await page.fill("[data-void] input", "Incorrect count");
    await page.click("[data-void] button");
    await page.waitForSelector(".ap-receipt .business-voided");
    await receipt("GRN-483", 4, 1);
    await page.keyboard.press("Escape");
    await page
      .locator("#ap-match-panel")
      .getByText(/GRN-483/)
      .waitFor();
    assert(await page.isDisabled("#approve-document"));
    await evidence("partial-match");
    await page.click("#ap-match-panel [data-receive]");
    await receipt("GRN-484", 6, 0);
    await page.keyboard.press("Escape");
    await page.waitForSelector("#approve-document:enabled");
    await evidence("three-way-match");
    await page.keyboard.press("Escape");
    await upload("duplicate.json", "1500.00");
    await page.waitForSelector("#ap-match-panel .ap-alert");
    assert(await page.isDisabled("#approve-document"));
    await evidence("duplicate-invoice");
    await page.setViewportSize({ width: 390, height: 844 });
    assert(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth + 1,
      ),
    );
    await page.setViewportSize({ width: 1440, height: 1024 });
    await page.click(".ap-alert [data-document]");
    await page
      .locator("#business-dialog .detail-summary strong")
      .filter({ hasText: "corrected.json" })
      .waitFor();
    await page.fill("#document-review-note", "Matched both receipts");
    await page.click("#approve-document");
    await page.waitForSelector("#business-dialog[open]", { state: "hidden" });
    await page.waitForSelector("#page-documents .business-superseded");
    await page.click("#theme-toggle");
    await page.waitForTimeout(700);
    await evidence("verification-center");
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
    assert.deepEqual(errors, []);
    console.log(
      "Passed partial receiving, void, corrected submission, version diff, duplicate block and approved registration",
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
    await evidence("payables-error");
    throw err;
  } finally {
    await browser.close();
  }
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
