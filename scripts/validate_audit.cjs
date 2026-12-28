// Invoice audit page against a fresh local dashboard. Requires Playwright and Chrome.
const assert = require("node:assert/strict");
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BUSINESS_URL;
assert(
  base && ["127.0.0.1", "localhost"].includes(new URL(base).hostname),
  "Set BUSINESS_URL to a local test dashboard",
);
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_BIN || "/usr/bin/google-chrome",
    args: ["--no-sandbox"],
  });
  try {
    const page = await browser.newPage({ viewport: { width: 1400, height: 960 } });
    page.setDefaultTimeout(15000);
    const errors = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const evidence = async (name) => {
      if (process.env.BUSINESS_EVIDENCE)
        await page.screenshot({
          path: process.env.BUSINESS_EVIDENCE + "/" + name + ".png",
          fullPage: true,
        });
    };
    await page.goto(base + "/");
    await page.click('[data-page="audit"]');
    await page.waitForSelector("#audit-form");
    await page.click("#audit-run");
    await page.getByText("Choose a purchase register file first.").waitFor();

    await page.click("#audit-sample");
    await page.waitForSelector(".audit-card-risk");
    assert.equal(
      (await page.locator(".audit-card-risk strong").innerText()).replace(/\s/g, ""),
      "₹3,44,960",
    );
    assert.equal(await page.locator(".audit-table tbody tr").count(), 12);
    await evidence("invoice-audit");

    await page.selectOption("#audit-level", "high");
    assert.equal(await page.locator(".audit-table tbody tr").count(), 4);

    const download = page.waitForEvent("download");
    await page.click("#audit-report");
    assert.match((await download).suggestedFilename(), /^invoice-audit-.*\.html$/);

    // A wrong column choice changes the result; the rerun keeps the page usable.
    await page.click(".audit-columns summary");
    await page.selectOption('[data-audit-field="invoice_no"]', "");
    await page.click("#audit-rerun");
    await page.getByText("Audit run again with your columns.").waitFor();
    await page.getByText(/No supplier invoice number column was found/).waitFor();

    // Results survive the dashboard's background refresh.
    await page.waitForTimeout(2500);
    assert(await page.locator(".audit-card-risk").isVisible());

    await page.setInputFiles("#audit-file", {
      name: "register.csv",
      mimeType: "text/csv",
      buffer: Buffer.from("nothing,useful\n1,2\n"),
    });
    await page.click("#audit-run");
    await page.getByText(/Could not find the supplier and invoice total columns/).first().waitFor();

    await page.setViewportSize({ width: 390, height: 844 });
    await page.waitForTimeout(300);
    assert(
      !(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1)),
      "Audit page overflows on mobile",
    );
    assert.deepEqual(errors, []);
    console.log("Passed sample audit, level filter, report download, column rerun, errors and mobile layout");
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
