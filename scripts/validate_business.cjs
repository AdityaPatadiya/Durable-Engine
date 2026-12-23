/* Product journey against an isolated locally started workspace.
 * PLAYWRIGHT_MODULE=... CHROME_PATH=... BUSINESS_URL=http://127.0.0.1:8098 node scripts/validate_business.cjs
 */
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");
const base = process.env.BUSINESS_URL || "http://127.0.0.1:8098";
(async () => {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_PATH || "/usr/bin/google-chrome",
    headless: true,
    args: ["--no-sandbox", "--disable-dev-shm-usage"],
  });
  const context = await browser.newContext({
      viewport: { width: 1500, height: 1050 },
    }),
    page = await context.newPage(),
    errors = [];
  context.on("page", (p) => p.on("pageerror", (e) => errors.push(e.message)));
  page.on("pageerror", (e) => errors.push(e.message));
  const evidence = process.env.BUSINESS_EVIDENCE || "output/business-browser";
  await fs.mkdir(evidence, { recursive: true });
  async function api(route, body) {
    const r = await context.request[body === undefined ? "get" : "post"](
      base + "/v1/business" + route,
      body === undefined ? {} : { data: body },
    );
    assert(r.ok(), await r.text());
    return r.json();
  }
  async function until(read, accept) {
    for (let n = 0; n < 160; n++) {
      const value = await read();
      if (accept(value)) return value;
      await page.waitForTimeout(100);
    }
    throw Error("Expected business state did not arrive");
  }
  async function go(hash) {
    await page.goto(base + "/#" + hash);
    await page.locator("#page-" + hash + " .business-toolbar").waitFor();
  }
  async function close() {
    await page.locator("#business-dialog [data-close]").click();
  }
  async function install(id) {
    await go("templates");
    await page
      .locator(`#page-templates [data-install-template="${id}"]`)
      .click();
    await page.locator("#install-template-form button[type=submit]").click();
    if (id !== "warehouse-storefront")
      await page.locator("#workflow-canvas").waitFor();
  }
  async function run(id, values) {
    if (await page.locator("[data-business=close-builder]").isVisible())
      await page.locator("[data-business=close-builder]").click();
    await go("workflows");
    await page.locator(`[data-run-workflow="${id}"]`).click();
    for (const [key, value] of Object.entries(values))
      await page.locator(`[data-run-input="${key}"]`).fill(String(value));
    await page.locator("#start-workflow-form button[type=submit]").click();
    await page.locator("#run-detail-content").waitFor();
    const data = await api("/runs");
    return data.runs.find((r) => r.workflow === id);
  }
  try {
    await page.emulateMedia({ colorScheme: "light" });
    await install("shipment-change");
    const width = (selector) =>
      page.locator(selector).evaluate((el) => el.offsetWidth);
    async function holdAndMove(selector, dx, dy = 0) {
      const handle = page.locator(selector);
      await handle.scrollIntoViewIfNeeded();
      const box = await handle.boundingBox();
      const x = box.x + box.width / 2,
        y = box.y + box.height / 2;
      await page.mouse.move(x, y);
      await page.mouse.down();
      await page.mouse.move(x + dx, y + dy, { steps: 8 });
    }
    // Exercise both endpoints before releasing the pointer, including on a scrolled canvas.
    await page.locator("#workflow-canvas").evaluate((el) => {
      el.scrollLeft = 50;
    });
    const middle = page.locator('[data-node="instruction"]');
    const before = await middle.evaluate((el) => el.offsetTop);
    await holdAndMove('[data-drag="instruction"]', 12, 96);
    assert.equal(await middle.evaluate((el) => el.offsetTop), before + 96);
    async function checkLinks() {
      const gaps = await page
        .locator(".workflow-edges g")
        .evaluateAll((groups) =>
          groups.map((group) => {
            const path = group.querySelector("path");
            const start = path
              .getPointAtLength(0)
              .matrixTransform(path.getScreenCTM());
            const end = path
              .getPointAtLength(path.getTotalLength())
              .matrixTransform(path.getScreenCTM());
            const box = (id) =>
              document
                .querySelector(`[data-node="${id}"]`)
                .getBoundingClientRect();
            const source = box(group.dataset.from),
              target = box(group.dataset.to);
            return Math.max(
              Math.abs(start.x - source.right),
              Math.abs(end.x - target.left),
              Math.abs(start.y - source.top - source.height / 2),
              Math.abs(end.y - target.top - target.height / 2),
            );
          }),
        );
      assert.equal(gaps.length, 2);
      assert(
        gaps.every((gap) => gap < 1),
        JSON.stringify(gaps),
      );
    }
    await checkLinks();
    await page.mouse.up();
    await checkLinks();
    await page.locator("#save-workflow").click();
    await page.locator('[data-run-workflow="shipment-change"]').waitFor();
    const shipmentFlow = await api("/workflows/shipment-change");
    assert.equal(
      shipmentFlow.steps.find((s) => s.id === "instruction").position.y,
      before + 96,
    );
    assert.equal(
      await page
        .locator(".sidebar")
        .getByText("Local workspace")
        .count(),
      1,
    );
    const originalWidth = await width(".sidebar");
    await holdAndMove("#sidebar-resizer", 56);
    await page.mouse.up();
    assert.equal(await width(".sidebar"), originalWidth + 56);
    await page.click("#theme-toggle");
    await page.reload();
    await page.locator('[data-run-workflow="shipment-change"]').waitFor();
    assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
    assert.equal(await width(".sidebar"), originalWidth + 56);
    await page.click("#sidebar-toggle");
    assert((await width(".sidebar")) < originalWidth);
    await page.click("#sidebar-toggle");
    await page.locator("#sidebar-resizer").press("Enter");
    assert.equal(await width(".sidebar"), originalWidth);
    await page.click('[data-edit-workflow="shipment-change"]');
    const inspector = await width("#workflow-properties");
    await holdAndMove("#properties-resizer", -40);
    await page.mouse.up();
    assert.equal(await width("#workflow-properties"), inspector + 40);
    await checkLinks();
    await page.locator("#properties-resizer").press("Enter");
    await page.setViewportSize({ width: 810, height: 800 });
    assert(
      await page
        .locator(".sidebar nav")
        .evaluate((el) => el.scrollWidth <= el.clientWidth),
    );
    await page.setViewportSize({ width: 390, height: 844 });
    assert(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    );
    await page.goto(base + "/partner");
    assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
    await page.click("#theme-toggle");
    assert.equal(
      await page.locator("html").getAttribute("data-theme"),
      "light",
    );
    await page.setViewportSize({ width: 1500, height: 1050 });
    await install("order-fulfillment");
    assert.equal(await page.locator(".workflow-node").count(), 8);
    assert((await page.locator(".workflow-edges path").count()) > 6);
    await page.locator("#condition-value").fill("50000");
    await page.locator("#node-form button[type=submit]").click();
    await page.locator("#save-workflow").click();
    await page.locator('[data-run-workflow="order-fulfillment"]').waitFor();
    await go("templates");
    const copyId = "trade-orders-" + Date.now();
    await page.locator('[data-business="publish-template"]').click();
    await page.locator("#template-source").selectOption("order-fulfillment");
    await page.locator("#template-name").fill("Trade counter orders");
    await page.locator("#template-id").fill(copyId);
    await page.locator("#publish-template-form button[type=submit]").click();
    await page.locator(`[data-install-template="${copyId}"]`).waitFor();
    await go("workflows");
    await page.locator('[data-run-workflow="order-fulfillment"]').click();
    await page.locator("#clear-inputs").click();
    await page.locator("#saved-record").selectOption("1");
    await page.locator('[data-run-input="quantity"]').fill("3");
    assert.equal(
      await page.locator('[data-run-input="sku"]').inputValue(),
      "LBL-100X150",
    );
    assert.equal(
      await page.locator('[data-run-input="amount"]').inputValue(),
      "2670.00",
    );
    await close();
    const reference = "BROWSER-" + Date.now();
    let started = await run("order-fulfillment", {
      order_id: reference,
      amount: 75000,
    });
    await until(
      () => api("/runs/" + started.id),
      (r) => r.state === "waiting_approval",
    );
    await close();
    await go("approvals");
    await page.locator("[data-approval]").first().click();
    await page
      .locator('[data-approval-field="address"]')
      .fill("Reviewed destination 42");
    await page
      .locator("#approval-note")
      .fill("Checked customer address in browser validation");
    await page.locator("#approval-review-form button[type=submit]").click();
    const completed = await until(
      () => api("/runs/" + started.id),
      (r) => ["completed", "attention"].includes(r.state),
    );
    assert.equal(completed.state, "completed");
    assert.equal(completed.current_input.address, "Reviewed destination 42");
    const shipment = completed.steps.find((s) => s.id === "ship").output;
    assert(shipment.reservation_id);
    await go("cases");
    await page.locator("#case-search").fill(reference);
    await page.locator(`[data-case="${started.case_id}"]`).click();
    await page.locator("#case-note").fill("Cross-application shipment checked");
    await page.locator("#case-note-form button[type=submit]").click();
    await page.screenshot({
      path: path.join(evidence, "case.png"),
      fullPage: true,
    });
    await close();
    await install("supplier-invoice");
    const customPo = "PO-TEST-" + Date.now();
    await api("/purchase-orders", {
      id: customPo,
      partner_id: "westline",
      currency: "INR",
      total: "500.00",
      items: [{ sku: "STN-BC-45", quantity: 1, unit_price: "500.00" }],
    });
    await page.locator('[data-business="close-builder"]').click();
    await go("workflows");
    await page.locator('[data-run-workflow="supplier-invoice"]').click();
    await page.locator("#saved-record").selectOption("0");
    assert.equal(
      await page.locator('[data-run-input="po_number"]').inputValue(),
      customPo,
    );
    assert.equal(
      await page.locator('[data-run-input="partner_id"]').inputValue(),
      "westline",
    );
    await close();
    started = await run("supplier-invoice", { reference: "INV-" + Date.now() });
    await until(
      () => api("/runs/" + started.id),
      (r) => r.state === "waiting_document",
    );
    await close();
    const invoiceName = "invoice-" + Date.now() + ".pdf";
    const partner = await context.newPage();
    await partner.goto(base + "/partner");
    await partner.locator(`[data-case-id="${started.case_id}"]`).waitFor();
    const sample = await context.request.get(
      base + "/v1/business/samples/invoice.pdf",
    );
    await partner
      .locator(`[data-case-id="${started.case_id}"] input[type=file]`)
      .setInputFiles({
        name: invoiceName,
        mimeType: "application/pdf",
        buffer: await sample.body(),
      });
    await partner.locator(`[data-case-id="${started.case_id}"] button`).click();
    await partner.getByRole("heading", { name: invoiceName }).waitFor();
    await partner.screenshot({
      path: path.join(evidence, "partner.png"),
      fullPage: true,
    });
    await partner.close();
    await go("documents");
    await page
      .locator("tr")
      .filter({ hasText: invoiceName })
      .first()
      .getByRole("button", { name: "Review", exact: true })
      .click();
    await page.locator("#check-invoice").click();
    await page
      .locator("#document-review-note")
      .fill("Matched original invoice and purchase order");
    await page.locator("#approve-document").click();
    await until(
      () => api("/runs/" + started.id),
      (r) => r.state === "completed",
    );
    // Prepare a difference in the isolated local example applications so the
    // preview/apply/review journey can be repeated in the same test workspace.
    for (const [id, collection, values] of [
      [
        "local-warehouse",
        "inventory",
        {
          name: "Cordless 2D barcode scanner, charging dock included",
          quantity: 100,
          price: 28900,
        },
      ],
      [
        "local-storefront",
        "products",
        { name: "2D barcode scanner with USB cradle", stock: 20, price: 29950 },
      ],
    ]) {
      const record = (
        await api("/applications/" + id + "/records/" + collection)
      ).records.find((r) => r.id === "BC-2D-4500");
      const response = await context.request.put(
        base +
          "/v1/business/applications/" +
          id +
          "/records/" +
          collection +
          "/BC-2D-4500",
        {
          data: {
            expected_version: record.version,
            data: { ...record.data, ...values },
          },
        },
      );
      assert(response.ok(), await response.text());
    }
    await install("warehouse-storefront");
    await go("synchronization");
    await page.locator('[data-sync-preview="warehouse-storefront"]').click();
    await page.locator("[data-apply-sync]").waitFor();
    await page.screenshot({
      path: path.join(evidence, "sync-preview.png"),
      fullPage: true,
    });
    await page.locator("[data-apply-sync]").click();
    await page
      .locator("[data-resolve-sync][data-source-side=left]")
      .first()
      .waitFor();
    await page
      .locator("[data-resolve-sync][data-source-side=left]")
      .first()
      .click();
    await page
      .locator("#sync-resolution-note")
      .fill("Warehouse product name selected");
    await page.locator("#sync-resolution-form button[type=submit]").click();
    await page.locator("#sync-detail-content .business-completed").waitFor();
    await close();
    await go("workflows");
    await page.locator('[data-business="new-workflow"]').click();
    await page.locator("#new-workflow-id").fill("browser-custom");
    await page.locator("#new-workflow-form button[type=submit]").click();
    await page.locator("#add-node-kind").selectOption("condition");
    await page.locator("#add-node").click();
    await page.locator("#condition-path").fill("input.reference");
    await page.locator("#condition-op").selectOption("eq");
    await page.locator("#condition-value").fill("REF-1001");
    await page.locator("#node-form button[type=submit]").click();
    await page.screenshot({
      path: path.join(evidence, "builder.png"),
      fullPage: true,
    });
    await page.locator("#save-workflow").click();
    await page.locator('[data-run-workflow="browser-custom"]').waitFor();
    started = await run("browser-custom", {});
    await until(
      () => api("/runs/" + started.id),
      (r) => r.state === "completed",
    );
    await close();
    await go("applications");
    await page.locator('[data-business="new-application"]').click();
    await page.locator("#application-name").fill("Browser HTTP adapter");
    await page.locator("#application-id").fill("browser-http-adapter");
    await page.locator("#application-kind").selectOption("http");
    await page.locator("#application-url").fill("http://127.0.0.1:8090");
    await page.locator("#add-connection-operation").click();
    await page.locator(".operation-name").fill("ticket.create");
    await page.locator(".operation-path").fill("/api/tickets");
    await page.locator("#application-form button[type=submit]").click();
    await page.locator("#business-dialog").waitFor({ state: "hidden" });
    const adapter = await api("/applications/browser-http-adapter");
    assert.equal(adapter.operations["ticket.create"].path, "/api/tickets");
    assert.equal(adapter.operations["ticket.create"].idempotency, "none");
    await page.setViewportSize({ width: 390, height: 844 });
    await go("documents");
    await page.screenshot({
      path: path.join(evidence, "mobile.png"),
      fullPage: true,
    });
    assert(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= window.innerWidth,
      ),
    );
    assert.deepEqual(errors, []);
    console.log(
      JSON.stringify({
        ok: true,
        journeys: [
          "live drag connectors and saved block positions",
          "resize and collapse navigation, resize properties, tablet and mobile layouts",
          "persistent dashboard and partner portal themes",
          "visual builder create and save",
          "publish a saved workflow as a workspace template",
          "select inventory and purchase orders from the database",
          "edited manager approval",
          "dependent stock reservation and shipment",
          "case search and notes",
          "partner PDF upload",
          "purchase-order match and document approval",
          "two-way synchronization preview/apply/conflict review",
          "guided HTTP action setup",
          "mobile viewport",
        ],
        evidence,
      }),
    );
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
