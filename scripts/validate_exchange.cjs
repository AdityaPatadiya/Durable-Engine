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
    assert(
      Object.values((await api("invoice-exchange")).destinations).every(
        (d) => !d.ready,
      ),
    );
    await page.click(
      '#page-documents [data-upload-case="' + run.case_id + '"]',
    );
    await page.waitForSelector("#document-request");
    await page.setInputFiles(
      "#document-file",
      require("node:path").resolve(
        __dirname,
        "../examples/payables/rivermill.edi",
      ),
    );
    await page.click("#document-upload-submit");
    await page.waitForSelector("#approve-document:enabled");
    assert.equal(
      await page.inputValue("[data-invoice-field=invoice_number]"),
      "RM-207",
    );
    await page.fill(
      "#document-review-note",
      "Checked EDI invoice against receipt",
    );
    await page.click("#approve-document");
    await page.waitForSelector("#business-dialog[open]", { state: "hidden" });
    await page.click("[data-exchange=all]");
    for (const [provider, party, account, part] of [
      ["edifact", "buyer01", "", "INVOIC:D:96A:UN"],
      ["tally", "Rivermill", "Purchases", "<AMOUNT>-1500.00</AMOUNT>"],
      ["sap", "C100", "T1", "DocumentLines"],
      ["zoho", "123", "456", "vendor_id"],
    ]) {
      await page.click('[data-erp="' + provider + '"]');
      await page.fill("#erp-form [name=party]", party);
      if (account) await page.fill("#erp-form [name=account]", account);
      await page.click("#erp-form button");
      await page.waitForSelector("#erp-download");
      assert((await page.innerText("#erp-preview pre")).includes(part));
      assert.equal(await page.locator("#erp-send").count(), 0);
      const download = page.waitForEvent("download");
      await page.click("#erp-download");
      assert(
        require("node:fs")
          .readFileSync(await (await download).path(), "utf8")
          .includes(part),
      );
      if (provider === "edifact") await evidence("invoice-exchange");
      await page.fill("#erp-form [name=party]", "changed");
      assert.equal(await page.locator("#erp-download").count(), 0);
    }
    await page.setViewportSize({ width: 390, height: 844 });
    assert(
      await page
        .locator("dialog[open]")
        .evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
    );
    assert.deepEqual(errors, []);
    console.log(
      "Approved an EDI invoice and verified all four export formats and mobile layout.",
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
    await evidence("exchange-error");
    throw err;
  } finally {
    await browser.close();
  }
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
