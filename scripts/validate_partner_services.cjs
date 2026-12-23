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
    const status = await api("partner-services");
    assert(
      !status.imap && !status.smtp && !status.gst && !status.partners.length,
      "Use a fresh workspace without provider credentials.",
    );
    await page.click("[data-services]");
    const form = page.locator("#partner-service-form");
    await form.locator("[name=partner_id]").fill(order.partner_id);
    await form.locator("[name=email]").fill("billing@rivermill.example");
    await form.locator("[name=receive_email]").check();
    await form.locator("[name=send_decisions]").check();
    await form.locator("button[type=submit]").click();
    await page.waitForSelector("[data-service-edit]");
    await page.setInputFiles(
      "#import-email input",
      require("node:path").resolve(
        __dirname,
        "../examples/payables/rivermill.eml",
      ),
    );
    await page.click("#import-email button");
    await page.waitForSelector(".service-gst .business-format_only");
    assert.equal(
      await page.inputValue("[data-invoice-field=supplier_gstin]"),
      "27ABCDE1234F1Z0",
    );
    assert(await page.isEnabled("#approve-document"));
    await evidence("email-invoice");
    await page.fill(
      "#document-review-note",
      "Verified the sample against the order.",
    );
    await page.click("#approve-document");
    await page.waitForSelector("#business-dialog[open]", { state: "hidden" });
    await page.click("[data-services]");
    await page.waitForSelector(".service-log .business-queued");
    assert.equal(
      (await api("partner-services")).outgoing[0].decision,
      "approved",
    );
    await evidence("partner-services");
    await page.click("[data-service-edit]");
    await form.locator("[name=gstin]").fill("27ABCDE1234F1Z0");
    await form.locator("button[type=submit]").click();
    await page.waitForSelector("#service-partners-list .business-unconfigured");
    assert(await page.isDisabled("[data-gst-check]"));
    await page.setViewportSize({ width: 390, height: 844 });
    assert(
      await page
        .locator("dialog[open]")
        .evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
    );
    assert.deepEqual(errors, []);
    console.log(
      "Passed partner setup, email import, GST display, approval, queue and mobile layout",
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
    await evidence("partner-services-error");
    throw err;
  } finally {
    await browser.close();
  }
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
