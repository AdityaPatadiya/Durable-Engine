// Use a fresh isolated dashboard. This test installs examples and creates records.
const assert = require("node:assert/strict");
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BUSINESS_URL;
assert(base, "Set BUSINESS_URL to an empty local test workspace");
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_BIN || "/usr/bin/google-chrome",
    args: ["--no-sandbox"],
  });
  try {
    const page = await browser.newPage({
      viewport: { width: 1400, height: 960 },
    });
    page.setDefaultTimeout(15000);
    // Engine pages are hidden from the Parakh sidebar unless the console is switched on.
    await page.addInitScript(() =>
      localStorage.setItem("parakh-engine-console", "1"),
    );
    const errors = [];
    page.on("pageerror", (error) => errors.push(error.message));
    const nav = async (pageId) => page.click('[data-page="' + pageId + '"]');
    const get = async (path) =>
      (await page.request.get(base + "/v1/business/" + path)).json();
    const post = async (path, data) => {
      const res = await page.request.post(base + path, { data });
      assert(res.ok(), await res.text());
      return res.json();
    };
    assert.equal((await get("workspace")).event_count, 0);
    await page.goto(base + "/#engine");
    for (const example of ["shipment", "security"]) {
      await page.click('[data-workspace="tour"][data-key="' + example + '"]');
      await page.waitForSelector("#ws-tour .ws-active");
      await page.getByText("Review and delivery complete").waitFor();
      assert((await page.locator("#ws-tour .business-succeeded").count()) >= 3);
      await page.locator("#ws-tour .ws-node").last().click();
      await page.waitForSelector(".ws-results details[open]");
      await page.keyboard.press("Escape");
    }
    assert.equal((await get("workspace")).event_count, 0);
    await post("/v1/business/examples/install", {});
    await post("/v1/pipelines/demo-sensors/events", {
      id: "check",
      type: "provenanceguard.alert.temperature",
      source: "urn:test",
      data: { pallet_id: "PLT-044", partner_id: "demo-partner" },
    });
    await nav("documents");
    await page.click("#page-documents [data-upload-request]");
    await page.setInputFiles("#document-file", {
      name: "inspection.json",
      mimeType: "application/json",
      buffer: Buffer.from(
        JSON.stringify({
          pallet_id: "PLT-044",
          decision: "hold",
          inspector: "Operator",
        }),
      ),
    });
    await page.click("#document-upload-submit");
    await page.fill('[data-report="pallet_id"]', "wrong");
    await page.click("#check-invoice");
    await page.waitForSelector("#invoice-validation .business-needs_review");
    assert(await page.isDisabled("#approve-document"));
    await page.fill('[data-report="pallet_id"]', "PLT-044");
    await page.selectOption('[data-report="decision"]', "release");
    await page.click("#check-invoice");
    await page.fill("#document-review-note", "Verified");
    await page.click("#approve-document");
    await page.waitForSelector("#business-dialog[open]", { state: "hidden" });
    await page.selectOption("#ws-filter", "approved");
    await page.waitForSelector("#page-documents [data-document]");
    await nav("activity");
    await page.selectOption("#ws-kind", "workflow");
    await page.click("#ws-history [data-run-detail]");
    await page.waitForSelector("#run-detail-content .ws-active");
    await page.locator("#run-detail-content .ws-node").first().click();
    await page.waitForSelector("#run-detail-content details[open]");
    await page.keyboard.press("Escape");
    await nav("map");
    await page.selectOption("#ws-path", "workflow/demo-inspection");
    await page
      .locator("#page-map .ws-node[data-workspace=node]")
      .first()
      .click();
    await page.waitForSelector("#business-dialog[open]");
    await page.keyboard.press("Escape");
    await page.click('[data-workspace="setup"][data-key="intellifim"]');
    await page.getByText(/INTELLIFIM_REVIEW_TOKEN/).waitFor();
    await page.keyboard.press("Escape");
    await nav("explorer");
    await page.fill("#ws-search input", "PLT-044");
    await page.selectOption("#ws-search [name=source]", "demo-sensors");
    await page.click("#ws-search button");
    await page
      .locator("#ws-events .ws-row")
      .filter({ hasText: "provenanceguard.alert.temperature" })
      .first()
      .click();
    await page.waitForSelector("#business-dialog [data-inspect-delivery]");
    await page.keyboard.press("Escape");
    await page.click("#theme-toggle");
    await page.setViewportSize({ width: 390, height: 844 });
    for (const id of ["home", "documents", "map", "activity", "explorer"]) {
      await nav(id);
      await page.waitForTimeout(250);
      assert(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth + 1,
        ),
        "overflow on " + id,
      );
    }
    assert.deepEqual(errors, []);
    console.log(
      "Passed both isolated tours, report correction and approval, run graph, topology, event search, receipts and mobile layout",
    );
  } finally {
    await browser.close();
  }
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
