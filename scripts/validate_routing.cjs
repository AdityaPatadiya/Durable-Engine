/* Run only against an isolated workspace. This creates local workflow definitions and runs. */
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const assert = require("node:assert/strict");
const base = process.env.BUSINESS_URL || "http://127.0.0.1:8098";
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_PATH || "/usr/bin/google-chrome",
    args: ["--no-sandbox"],
  });
  try {
    const page = await browser.newPage({
      viewport: { width: 1440, height: 950 },
    });
    const errors = [];
    page.on("pageerror", (e) => errors.push(e.message));
    page.setDefaultTimeout(10000);
    await page.goto(base + "/#routing");
    await page.click('[data-route-command="examples"]');
    await page.waitForFunction(() =>
      document.querySelector(
        "#page-workflows [data-edit-workflow=demo-inspection]",
      ),
    );
    await page.click('[data-route-command="subscription"]');
    await page.fill("#route-id", "send-review");
    await page.selectOption("#route-kind", "pipeline");
    await page.selectOption("#route-target", "local-demo");
    await page.fill("#route-pattern", "shipment.reviewed");
    await page.click(".routing-form button[type=submit]");
    await page.waitForSelector('[data-id="send-review"]');
    await page.click('[data-route-command="profile"]');
    await page.fill("#profile-id", "customer-check");
    await page.fill("#profile-name", "Customer check");
    await page.click(".routing-form button[type=submit]");
    await page.waitForSelector('[data-id="customer-check"]');
    await page.click('[data-route-command="import"]');
    await page.selectOption("#import-format", "fixed_width");
    await page.fill("#import-columns", "sku:3,qty:2");
    await page.setInputFiles("#import-file", {
      name: "items.txt",
      mimeType: "text/plain",
      buffer: Buffer.from("ABC12\n"),
    });
    await page.click(".routing-form button[type=submit]");
    await page
      .getByText(/file.record · local-demo/)
      .first()
      .waitFor();
    await page.click('[data-page="workflows"]');
    await page.click('[data-edit-workflow="demo-inspection"]');
    assert.equal(
      await page.locator("#extra-pipeline").inputValue(),
      "demo-sensors",
    );
    assert.equal(await page.locator("#add-node-kind option").count(), 15);
    await page.click('[data-node="report"]');
    assert.equal(
      await page.locator("#extra-profile").inputValue(),
      "inspection-report",
    );
    await page.click('[data-business="close-builder"]');
    await page.click('[data-business="new-workflow"]');
    await page.fill("#new-workflow-id", "browser-callback");
    await page.click("#new-workflow-form button");
    for (const kind of ["callback", "fanout"]) {
      await page.selectOption("#add-node-kind", kind);
      await page.click("#add-node");
    }
    await page.selectOption("#extra-pipeline", "local-demo");
    await page.fill("#extra-event_type", "review.done");
    await page.click("#save-workflow");
    await page.click('[data-run-workflow="browser-callback"]');
    await page.click("#start-workflow-form button[type=submit]");
    await page.click("[data-callback-step]");
    await page.fill("#callback-data", '{"ok":true}');
    await page.click(".routing-form button[type=submit]");
    await page.waitForSelector(
      "#run-detail-content .detail-summary .business-completed",
    );
    assert.equal(
      await page.locator("#run-detail-content [data-inspect-delivery]").count(),
      2,
    );
    await page.click("#run-detail-content [data-case]");
    await page.waitForSelector("#case-detail-content [data-inspect-delivery]");
    await page
      .locator("#case-detail-content [data-inspect-delivery]")
      .first()
      .click();
    await page.getByText("Delivery attempts").waitFor();
    assert.deepEqual(errors, []);
    console.log(
      "Passed routing, profiles, fixed-width import, builder, callback, fan-out and case receipts",
    );
  } finally {
    await browser.close();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
