/* Run against a locally started server. Requires Playwright in NODE_PATH or PLAYWRIGHT_MODULE. */
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || 'playwright');
const http = require('node:http');
const assert = require('node:assert/strict');
(async () => {
  const base = process.env.DURABLE_TEST_URL || 'http://127.0.0.1:8098';
  const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH || '/usr/bin/google-chrome', headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage'] });
  const page = await browser.newPage({ viewport: { width: 1440, height: 1080 } });
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  // Engine pages are hidden from the Parakh sidebar unless the console is switched on.
  await page.addInitScript(() => localStorage.setItem('parakh-engine-console', '1'));
  await page.goto(base+'/#ledger');
  await page.getByRole('heading', { name: 'Delivery ledger', exact: true }).waitFor();
  await page.getByText('Destination deliveries', { exact: true }).waitFor();
  await page.getByRole('button', { name: 'Publish an event', exact: true }).first().click();
  await page.locator('#event-dialog[open]').waitFor();
  await page.locator('#event-pipeline option').first().waitFor({ state: 'attached' });
  const eventId = await page.locator('#event-id').inputValue();
  await page.getByRole('button', { name: 'Persist event', exact: true }).click();
  await page.waitForFunction(() => !document.querySelector('#event-dialog').open);
  await page.waitForFunction(() => document.querySelector('#ledger-rows').textContent.includes('succeeded'));
  await page.getByRole('button', { name: 'Inspect', exact: true }).first().click();
  await page.locator('#delivery-dialog[open]').waitFor();
  assert((await page.locator('#delivery-json').textContent()).includes('payload_hash'));
  await page.getByRole('button', { name: 'Close delivery details' }).click();
  await page.screenshot({ path: 'docs/images/delivery-ledger.png', fullPage: true });
  await page.getByRole('link', { name: 'Connections', exact: true }).click();
  await page.locator('#pipeline-json').fill(JSON.stringify({id:'browser-example',name:'Browser example',destinations:[{name:'archive',kind:'sqlite',ordered:true}]}));
  await page.getByRole('button', { name: 'Save revision', exact: true }).click();
  await page.getByText(/^Saved revision \d+$/).waitFor();
  await page.locator('[data-pipeline="browser-example"]').waitFor();
  await page.screenshot({ path: 'docs/images/connections.png', fullPage: true });
  // A real local receiver applies an effect then reports an ambiguous failure.
  let effects = 0;
  const receiver = http.createServer((req, res) => { req.resume(); req.on('end', () => { effects++; res.writeHead(500); res.end('lost outcome'); }); });
  await new Promise(resolve => receiver.listen(0, '127.0.0.1', resolve));
  const receiverPort = receiver.address().port;
  try {
    await page.locator('#pipeline-json').fill(JSON.stringify({id:'browser-uncertain',name:'Browser uncertain receiver',destinations:[{name:'receiver',kind:'http',endpoint:`http://127.0.0.1:${receiverPort}/receive`,idempotency:'none'}]}));
    await page.getByRole('button', { name: 'Save revision', exact: true }).click();
    await page.getByText(/^Saved revision \d+$/).waitFor();
    await page.getByRole('link', { name: 'Delivery ledger', exact: true }).click();
    await page.getByRole('button', { name: 'Publish an event', exact: true }).first().click();
    await page.locator('#event-pipeline').selectOption('browser-uncertain');
    await page.getByRole('button', { name: 'Persist event', exact: true }).click();
    await page.waitForFunction(() => !document.querySelector('#event-dialog').open);
    await page.locator('#ledger-rows .state-uncertain').first().waitFor();
    await page.locator('#ledger-rows tr').filter({has: page.locator('.state-uncertain')}).first().getByRole('button', {name:'Inspect'}).click();
    await page.locator('#replay-reason').fill('Checked local receiver');
    await page.locator('#replay-form button[type="submit"]').click();
    await page.locator('#replay-error:not([hidden])').waitFor();
    assert((await page.locator('#replay-error').textContent()).includes('uncertain'));
    await page.locator('#recovery-action').selectOption('committed');
    await page.locator('#recovery-evidence').fill('Local receiver effect counter is exactly 1');
    await page.locator('#replay-form button[type="submit"]').click();
    await page.waitForFunction(() => !document.querySelector('#delivery-dialog').open);
    assert.equal(effects, 1);
  } finally { await new Promise(resolve => receiver.close(resolve)); }
  await page.getByRole('link', { name: 'Failure lab', exact: true }).click();
  await page.getByRole('button', { name: 'Run experiments', exact: true }).click();
  await page.getByText('Every experiment passed its assertions.', { exact: true }).waitFor({ timeout: 35000 });
  assert.equal(await page.locator('.lab-check').count(), 5);
  await page.getByRole('button', { name: 'Verify journal', exact: true }).click();
  await page.locator('#verify-result:not([hidden])').waitFor();
  assert((await page.locator('#verify-result').textContent()).includes('"ok": true'));
  await page.screenshot({ path: 'docs/images/failure-lab.png', fullPage: true });
  await page.getByRole('link', { name: 'Overview', exact: true }).click();
  await page.getByRole('button', { name: 'Run sample pipeline', exact: false }).click();
  await page.waitForFunction(() => document.querySelector('#metric-success').textContent.includes('40'), { timeout: 20000 });
  await page.click('#batch-events');
  await page.locator('#ws-events .ws-row').first().click();
  await page.waitForSelector('#business-dialog [data-inspect-delivery]');
  await page.click('#business-dialog [data-run]');
  await page.waitForSelector('#page-overview:not([hidden])');
  await page.setViewportSize({ width: 390, height: 844 });
  for (const hash of ['ledger','connections','lab']) {
    await page.goto(base + '/#' + hash);
    await page.locator('#page-' + hash + ':not([hidden])').waitFor();
    await page.waitForTimeout(300);
    const dimensions = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth }));
    assert(dimensions.scroll <= dimensions.client + 1, `Overflow on ${hash}: ${JSON.stringify(dimensions)}`);
  }
  await page.screenshot({ path: 'docs/images/mobile-lab.png', fullPage: true });
  assert.deepEqual(errors, []);
  await browser.close();
  console.log(JSON.stringify({ok:true,eventId,checks:['publish','inspect','pipeline revision','real failure lab','integrity verification','durable file demo and event trace','mobile overflow','browser errors','uncertain replay guard','operator reconciliation without resending']},null,2));
})().catch(error => { console.error(error); process.exit(1); });
