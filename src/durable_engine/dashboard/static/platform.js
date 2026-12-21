export function initPlatform({ api, toast, escape: esc, icon }) {
  const $ = (selector) => document.querySelector(selector);
  let pipelines = [];
  let rows = [];
  let report = null;
  let selectedDelivery = null;
  let refreshing = false;
  const stateBadge = (state) => `<span class="delivery-state state-${esc(state)}">${esc(state)}</span>`;
  const request = async (path, options) => {
    try { return await api(path, options); }
    catch (error) { toast(error.message); throw error; }
  };
  const post = (body) => ({ method: 'POST', body: JSON.stringify(body) });
  const pretty = (value) => JSON.stringify(value, null, 2);
  const samplePipeline = { id: 'my-application', name: 'My application', destinations: [{ name: 'archive', kind: 'sqlite', format: 'cloudevents', ordered: true, rate_per_second: 100 }] };

  $('#page-ledger').innerHTML = `
    <div class="platform-banner"><div><span class="eyebrow">DURABLE DELIVERY</span><h2>A record of what really happened.</h2><p>Events commit to disk before acceptance. Each destination has its own outcome, attempts and recovery history.</p></div><button class="button button-primary" id="publish-event">${icon('plus')}Publish an event</button></div>
    <p id="platform-error" class="platform-error" role="status" hidden></p>
    <div class="metric-grid" id="durable-metrics"></div>
    <section class="panel"><div class="panel-header"><div><h2>Destination deliveries</h2><p id="worker-health">Connecting to the journal…</p></div><div class="ledger-filters"><label>State<select id="ledger-state"><option value="">All states</option>${['pending', 'inflight', 'retry', 'succeeded', 'failed', 'uncertain'].map(s => `<option>${s}</option>`).join('')}</select></label><button class="button button-secondary" id="ledger-refresh">${icon('activity')}Refresh</button></div></div>
    <div class="table-scroll"><table><thead><tr><th>Delivery / event</th><th>Pipeline</th><th>Destination</th><th>State</th><th>Attempts</th><th>Accepted</th><th></th></tr></thead><tbody id="ledger-rows"></tbody></table></div>
    <div class="section-empty" id="ledger-empty"><h3>Your first durable event starts here</h3><p>Publish a sample, attach an application, or stream a file through the CLI.</p><button class="button button-primary" id="ledger-empty-publish">Publish an event</button></div><div class="ledger-footnote"><span id="ledger-page-note">Up to 100 deliveries per page.</span><button class="button button-secondary" id="ledger-next">Next page →</button><button class="button button-secondary" id="ledger-first">First page</button></div></section>
    <div class="info-note">${icon('info')}<p><strong>Uncertain means the receiver may already have applied the request.</strong> Check its receipt or business record before explicitly authorizing another attempt. An HTTP acknowledgement confirms delivery, not an entire business operation.</p></div>`;

  $('#page-connections').innerHTML = `
    <div class="connection-layout"><section class="panel"><div class="panel-header"><div><h2>Versioned pipelines</h2><p>Existing deliveries keep their original configuration and payload.</p></div><button class="button button-secondary" id="new-connection">${icon('plus')}New</button></div><div id="pipeline-list" class="pipeline-list"></div></section>
    <section class="panel pipeline-editor"><form id="pipeline-form"><div class="panel-header"><div><h2>Pipeline configuration</h2><p>SQLite for local storage, HTTP for your service, or a supported live adapter.</p></div></div><label for="pipeline-json" class="field-label">Configuration JSON<textarea id="pipeline-json" class="code-editor" spellcheck="false" rows="18" required></textarea></label><p class="footnote">Use <code>mapping</code> and <code>required_fields</code> to validate and adapt records. HTTP <code>idempotency: key</code> requires a receiver that atomically deduplicates the supplied key. Secret values belong in environment variables.</p><p class="form-error" id="pipeline-error" role="alert" hidden></p><div class="settings-footer"><span id="pipeline-revision">New pipeline</span><button class="button button-primary" type="submit">Save revision</button></div></form></section></div>
    <div class="attachment-grid"><article class="panel attachment-card"><span class="eyebrow">ANY APPLICATION</span><h3>A small API, a persistent outbox</h3><p>Install the independent Python client, or send a CloudEvent with any HTTP client. Keep your application separate.</p><pre>pip install -e clients/python\n\nfrom durable_engine_client import Client\nClient().publish(\n    {"order_id": "ORD-42"},\n    event_id="order-42-created",\n    source="urn:my-app",\n    event_type="order.created",\n    subject="ORD-42"\n)</pre><p>Use <code>SpoolingClient</code> when the engine may be offline. Replay the same source and event ID after a lost acknowledgement.</p></article>
    <article class="panel attachment-card"><span class="eyebrow">YOUR LOCAL PROJECTS</span><h3>IntelliFIM + ProvenanceGuard</h3><p><strong>IntelliFIM:</strong> an independent Kafka consumer commits each offset after durable acceptance. Original canonical events remain intact.</p><pre>durable-engine pipeline config/pipelines/intellifim.yaml\ndurable-engine bridge-intellifim --validate-schema</pre><p><strong>ProvenanceGuard:</strong> optional producer hooks persist sensor packets, alerts and blockchain feedback to a client outbox before forwarding.</p><pre>durable-engine pipeline config/pipelines/provenanceguard.yaml\n# In the ProvenanceGuard terminal:\nexport DURABLE_ENGINE_URL=http://127.0.0.1:8088</pre><p>Setup and precise guarantees: <code>docs/INTEGRATIONS.md</code>. These connections do not start either application's infrastructure.</p></article></div>
    <section class="panel attachment-card"><h3>API contracts and access</h3><p>Read <a href="/v1/openapi.json" target="_blank" rel="noopener">OpenAPI</a>, <a href="/v1/capabilities" target="_blank" rel="noopener">capabilities</a> or <a href="/v1/metrics" target="_blank" rel="noopener">Prometheus metrics</a>. Token-protected endpoints require the same bearer header as the client. Keep the platform on loopback for local use.</p><form id="platform-token-form" class="token-form"><label class="field-label" for="platform-token">Optional bearer token<input id="platform-token" type="password" autocomplete="off" placeholder="Only if configured on the server"></label><button class="button button-secondary" type="submit">Use token for this session</button></form><p class="footnote">Stored only in this browser tab's session storage. The server reads DURABLE_ENGINE_TOKEN; this field does not configure the server.</p></section>`;

  $('#page-lab').innerHTML = `
    <div class="platform-banner"><div><span class="eyebrow">BREAK IT. MEASURE IT. RECOVER IT.</span><h2>Recovery you can demonstrate.</h2><p>Kill an isolated worker after a receiver commits. Lose an HTTP response. Compare ordinary delivery with receipt reconciliation.</p></div><button class="button button-primary" id="run-lab">${icon('flask')}Run experiments</button></div>
    <div class="lab-scope"><span class="badge badge-neutral">Local / isolated storage</span><p>Experiments use a real subprocess, local HTTP receiver and SQLite databases. Only the isolated recovery lease clock is advanced to shorten the demo. Your active delivery journal is not modified.</p></div>
    <section class="panel"><div class="panel-header"><div><h2>Experiment results</h2><p id="lab-status" aria-live="polite">Ready when you are. Results come from measured outcomes.</p></div><button class="button button-secondary" id="lab-export" disabled>${icon('download')}Export evidence</button></div><div id="lab-results" class="lab-results"><div class="lab-placeholder"><span>01</span><div><h3>Crash after commit</h3><p>The receiver stores an effect. The worker dies before recording success.</p></div></div><div class="lab-placeholder"><span>02</span><div><h3>A response goes missing</h3><p>Compare uncertainty with a receiver that can return an atomic receipt.</p></div></div><div class="lab-placeholder"><span>03</span><div><h3>Payload integrity</h3><p>Detect deliberate corruption of an accepted payload in the lab copy.</p></div></div></div></section>
    <section class="panel attachment-card"><div class="verification-heading"><div><h3>Verify the active journal</h3><p>Check the local audit chain, event hashes, outbound payload hashes and SQLite integrity.</p></div><button class="button button-secondary" id="verify-journal">${icon('lock')}Verify journal</button></div><pre id="verify-result" hidden></pre><p class="footnote">Local hash checks detect corruption and inconsistent changes. They are not independently anchored proof against someone rewriting the entire database. These experiments do not certify an uptime SLA or survival of physical disk loss.</p></section>`;

  document.body.insertAdjacentHTML('beforeend', `
    <dialog id="event-dialog" class="run-dialog"><form id="event-form"><div class="dialog-header"><div><span class="eyebrow">DURABLE ACCEPTANCE</span><h2>Publish an event</h2><p>The source and event ID stay the same if you retry.</p></div><button type="button" class="icon-button" data-close="event-dialog" aria-label="Close publish event">${icon('x')}</button></div><div class="dialog-body"><div class="form-grid"><label class="field-label">Pipeline<select id="event-pipeline" required></select></label><label class="field-label">Event type<input id="event-type" value="order.created" required maxlength="200"></label><label class="field-label">Source<input id="event-source" value="urn:dashboard" required maxlength="500"></label><label class="field-label">Subject / ordering key<input id="event-subject" value="" maxlength="500"></label></div><label class="field-label">Stable event ID<input id="event-id" required maxlength="200"></label><label class="field-label">Event data (JSON object)<textarea id="event-data" class="code-editor" rows="7" required spellcheck="false">{}</textarea></label><p id="event-error" class="form-error" role="alert" hidden></p></div><div class="dialog-footer"><button type="button" class="button button-secondary" data-close="event-dialog">Cancel</button><button type="submit" class="button button-primary" id="event-submit">Persist event</button></div></form></dialog>
    <dialog id="delivery-dialog" class="record-dialog"><div class="dialog-header"><div><span class="eyebrow">PERSISTED DELIVERY</span><h2>Delivery details</h2></div><button class="icon-button" data-close="delivery-dialog" aria-label="Close delivery details">${icon('x')}</button></div><div class="delivery-inspector"><div id="delivery-summary"></div><pre id="delivery-json"></pre><form id="replay-form" hidden><h3>Recovery decision</h3><div id="resolution-controls" hidden><label class="field-label">After checking the receiver<select id="recovery-action"><option value="replay">Replay with explicit duplicate risk</option><option value="committed">Record verified completion</option><option value="not_applied">Confirmed not applied — queue again</option></select></label><label id="recovery-evidence-label" class="field-label" hidden>Receiver evidence reference<input id="recovery-evidence" maxlength="2000" placeholder="Receipt ID, business record or investigation reference"></label></div><p>Reuse the original delivery ID and frozen payload. Prior attempts stay in the history.</p><label class="field-label">Operator reason<input id="replay-reason" required maxlength="1000" placeholder="What did you verify or fix?"></label><label class="force-replay" id="force-replay-label" hidden><input type="checkbox" id="force-replay">I checked the receiver and accept the risk of a duplicate effect.</label><p id="replay-error" class="form-error" role="alert" hidden></p><button class="button button-primary" type="submit">Replay delivery</button></form></div></dialog>`);

  let cursor = 0;
  function renderRows() {
    $('#ledger-rows').innerHTML = rows.map(row => `<tr><td><strong class="mono delivery-id">${esc(row.id.slice(0, 12))}</strong><small class="row-secondary">event ${esc(row.event_seq)} · ${esc(row.subject || 'no subject')}</small></td><td>${esc(row.pipeline)}</td><td>${esc(row.destination)}<small class="row-secondary">${esc(row.config.kind)}</small></td><td>${stateBadge(row.state)}</td><td>${row.attempts}${row.replay_count ? `<small class="row-secondary">${row.replay_count} replays</small>` : ''}</td><td>${esc(new Date(row.created * 1000).toLocaleTimeString())}</td><td><button class="button button-secondary" data-delivery="${esc(row.id)}">Inspect</button></td></tr>`).join('');
    $('#ledger-empty').hidden = rows.length > 0;
    $('#ledger-next').disabled = rows.length < 100;
    $('#ledger-first').disabled = cursor === 0;
    $('#ledger-page-note').textContent = `Showing ${rows.length} deliveries${cursor ? ` after cursor ${cursor}` : ''}. Pages contain up to 100 deliveries.`;
  }

  async function refresh() {
    if (refreshing) return;
    refreshing = true;
    try {
      const [status, ledger] = await Promise.all([api('/v1/status'), api(`/v1/deliveries?limit=100&after=${cursor}&state=${encodeURIComponent($('#ledger-state').value)}`)]);
      pipelines = status.pipelines;
      rows = ledger.deliveries;
      const counts = status.deliveries;
      $('#platform-error').hidden = true;
      $('#durable-metrics').innerHTML = [['Accepted events', status.events, 'Persisted before the API acknowledges'], ['Successful deliveries', counts.succeeded || 0, 'Destination acknowledged'], ['Uncertain outcomes', counts.uncertain || 0, 'Inspect before authorizing replay'], ['Failed deliveries', counts.failed || 0, 'Rejected or retry budget exhausted']].map(([title, value, note]) => `<article class="metric-card"><div class="metric-label">${title}</div><div class="metric-value">${value}</div><div class="metric-note">${note}</div></article>`).join('');
      $('#worker-health').textContent = `${status.workers.length} active worker${status.workers.length === 1 ? '' : 's'} · ${['pending', 'retry', 'inflight'].reduce((sum, key) => sum + (counts[key] || 0), 0)} queued or in flight · oldest pending ${Math.round(status.oldest_pending_seconds)}s${status.worker_error ? ' · worker stopped' : ''}`;
      $('#pipeline-list').innerHTML = pipelines.map(p => `<button class="pipeline-item" data-pipeline="${esc(p.id)}"><strong>${esc(p.name)}</strong><span>${esc(p.id)} · revision ${p.revision}</span><small>${p.destinations.map(d => `${esc(d.name)} / ${esc(d.kind)}`).join(' · ')}${p.enabled ? '' : ' · paused'}</small></button>`).join('');
      const selected = $('#event-pipeline').value;
      // Preserve form state while a publish dialog is open.
      if (!$('#event-dialog').open) $('#event-pipeline').innerHTML = pipelines.filter(p => p.enabled).map(p => `<option value="${esc(p.id)}">${esc(p.name)}</option>`).join('');
      if (selected && [...$('#event-pipeline').options].some(o => o.value === selected)) $('#event-pipeline').value = selected;
      renderRows();
    } catch (error) {
      $('#platform-error').textContent = `${error.message} If the server requires a token, enter it in Connections → API contracts and access.`;
      $('#platform-error').hidden = false;
    } finally { refreshing = false; }
  }

  async function openEvent() {
    try { pipelines = (await request('/v1/pipelines')).pipelines; }
    catch { return; }
    if (!pipelines.some(p => p.enabled)) { toast('Create or enable a pipeline first.'); return; }
    const previous = $('#event-pipeline').value;
    $('#event-pipeline').innerHTML = pipelines.filter(p => p.enabled).map(p => `<option value="${esc(p.id)}">${esc(p.name)}</option>`).join('');
    if ([...$('#event-pipeline').options].some(p => p.value === previous)) $('#event-pipeline').value = previous;
    if ($('#event-data').value === '{}' && !$('#event-subject').value) {
      const library = await api('/v1/business/templates').catch(() => null);
      const order = library?.templates.find(t => t.id === 'order-fulfillment')?.definition.sample_input;
      if (order?.order_id) {
        $('#event-subject').value = order.order_id;
        $('#event-data').value = pretty({ ...order, status: 'created' });
      }
    }
    $('#event-id').value = crypto.randomUUID();
    $('#event-error').hidden = true;
    $('#event-dialog').showModal();
  }
  $('#publish-event').onclick = openEvent;
  $('#ledger-empty-publish').onclick = openEvent;
  $('#event-form').onsubmit = async (event) => {
    event.preventDefault();
    $('#event-submit').disabled = true;
    try {
      const envelope = { specversion: '1.0', id: $('#event-id').value, source: $('#event-source').value, type: $('#event-type').value, subject: $('#event-subject').value, data: JSON.parse($('#event-data').value) };
      const accepted = await api(`/v1/pipelines/${encodeURIComponent($('#event-pipeline').value)}/events`, post(envelope));
      $('#event-dialog').close();
      cursor = 0;
      toast(`${accepted.duplicate ? 'Already accepted' : 'Persisted'} · ${accepted.deliveries.length} destination deliveries`);
      await refresh();
    } catch (error) { $('#event-error').textContent = error.message; $('#event-error').hidden = false; }
    finally { $('#event-submit').disabled = false; }
  };
  $('#ledger-state').onchange = () => { cursor = 0; void refresh(); };
  $('#ledger-refresh').onclick = () => void refresh();
  $('#ledger-next').onclick = () => { cursor = rows.at(-1)?.cursor || cursor; void refresh(); };
  $('#ledger-first').onclick = () => { cursor = 0; void refresh(); };
  $('#pipeline-json').value = pretty(samplePipeline);
  $('#new-connection').onclick = () => { $('#pipeline-json').value = pretty(samplePipeline); $('#pipeline-revision').textContent = 'New pipeline'; $('#pipeline-json').focus(); };
  $('#pipeline-form').onsubmit = async (event) => {
    event.preventDefault();
    const button = event.submitter;
    button.disabled = true;
    try {
      const config = JSON.parse($('#pipeline-json').value);
      const saved = await api(`/v1/pipelines/${encodeURIComponent(config.id)}`, { method: 'PUT', body: JSON.stringify(config) });
      $('#pipeline-revision').textContent = `Saved revision ${saved.revision}`;
      $('#pipeline-error').hidden = true;
      toast('Pipeline revision saved. Existing deliveries keep their original configuration.');
      await refresh();
    } catch (error) { $('#pipeline-error').textContent = error.message; $('#pipeline-error').hidden = false; }
    finally { button.disabled = false; }
  };

  document.addEventListener('click', async (event) => {
    const pipelineButton = event.target.closest('[data-pipeline]');
    if (pipelineButton) {
      const pipeline = pipelines.find(p => p.id === pipelineButton.dataset.pipeline);
      const { revision, ...config } = pipeline;
      $('#pipeline-json').value = pretty(config);
      $('#pipeline-revision').textContent = `Editing revision ${revision}`;
    }
    const button = event.target.closest('[data-delivery]');
    if (!button) return;
    try {
      selectedDelivery = await request(`/v1/deliveries/${button.dataset.delivery}`);
      $('#delivery-summary').innerHTML = `${stateBadge(selectedDelivery.state)}<span>${esc(selectedDelivery.destination)} · ${selectedDelivery.attempts} attempts</span>`;
      $('#delivery-json').textContent = pretty(selectedDelivery);
      $('#replay-form').hidden = !['failed', 'uncertain'].includes(selectedDelivery.state);
      $('#force-replay-label').hidden = selectedDelivery.state !== 'uncertain';
      $('#force-replay').checked = false;
      $('#resolution-controls').hidden = selectedDelivery.state !== 'uncertain';
      $('#recovery-action').value = 'replay';
      $('#replay-form button[type="submit"]').textContent = 'Replay delivery';
      $('#recovery-evidence').value = '';
      $('#recovery-evidence').required = false;
      $('#recovery-evidence-label').hidden = true;
      $('#replay-reason').value = '';
      $('#replay-error').hidden = true;
      $('#delivery-dialog').showModal();
    } catch { /* request already displays an error */ }
  });
  $('#recovery-action').onchange = () => {
    const resolving = $('#recovery-action').value !== 'replay';
    $('#recovery-evidence-label').hidden = !resolving;
    $('#recovery-evidence').required = resolving;
    $('#force-replay-label').hidden = resolving;
    $('#replay-form button[type="submit"]').textContent = resolving ? 'Record decision' : 'Replay delivery';
  };
  $('#replay-form').onsubmit = async (event) => {
    event.preventDefault();
    event.submitter.disabled = true;
    try {
      const action = selectedDelivery.state === 'uncertain' ? $('#recovery-action').value : 'replay';
      if (action === 'replay') {
        await api(`/v1/deliveries/${selectedDelivery.id}/replay`, post({ reason: $('#replay-reason').value, force: $('#force-replay').checked }));
      } else {
        await api(`/v1/deliveries/${selectedDelivery.id}/resolve`, post({ decision: action, reason: $('#replay-reason').value, evidence: $('#recovery-evidence').value }));
      }
      $('#delivery-dialog').close();
      toast(action === 'committed' ? 'Verified completion recorded as an operator assertion.' : 'Delivery queued with its original payload and identity.');
      await refresh();
    } catch (error) { $('#replay-error').textContent = error.message; $('#replay-error').hidden = false; }
    finally { event.submitter.disabled = false; }
  };

  async function pollLab() {
    try {
      const result = await api('/v1/lab');
      $('#run-lab').disabled = result.running;
      $('#lab-status').textContent = result.running ? 'Running a real worker crash and local HTTP experiments…' : result.report ? (result.report.ok ? 'Every experiment passed its assertions.' : 'An experiment needs attention. Inspect its evidence.') : 'Ready when you are. Results come from measured outcomes.';
      if (result.report) {
        report = result.report;
        $('#lab-export').disabled = false;
        $('#lab-results').innerHTML = report.checks?.map(check => `<article class="lab-check"><span class="check-mark ${check.passed ? '' : 'check-failed'}">${icon(check.passed ? 'check-circle' : 'alert')}</span><div><h3>${esc(check.name)}</h3><details><summary>Measured evidence</summary><pre>${esc(pretty(check.evidence))}</pre></details></div>${stateBadge(check.passed ? 'succeeded' : 'failed')}</article>`).join('') || `<p class="platform-error">${esc(report.error || 'Experiment failed')}</p>`;
      }
      if (result.running) setTimeout(pollLab, 1000);
    } catch (error) { $('#run-lab').disabled = false; $('#lab-status').textContent = error.message; }
  }
  $('#run-lab').onclick = async () => {
    $('#run-lab').disabled = true;
    try { await request('/v1/lab', post({})); await pollLab(); }
    catch { $('#run-lab').disabled = false; }
  };
  $('#lab-export').onclick = () => {
    const url = URL.createObjectURL(new Blob([pretty(report)], { type: 'application/json' }));
    const link = document.createElement('a'); link.href = url; link.download = 'durable-engine-failure-evidence.json'; link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };
  $('#verify-journal').onclick = async () => {
    $('#verify-journal').disabled = true;
    try { const result = await request('/v1/verify'); $('#verify-result').textContent = pretty(result); $('#verify-result').hidden = false; }
    catch { /* request displays error */ }
    finally { $('#verify-journal').disabled = false; }
  };
  $('#platform-token-form').onsubmit = (event) => {
    event.preventDefault();
    const token = $('#platform-token').value.trim();
    if (token) sessionStorage.setItem('durable-token', token); else sessionStorage.removeItem('durable-token');
    $('#platform-token').value = '';
    toast(token ? 'Bearer token applied for this browser session.' : 'Browser token cleared.');
    void refresh();
  };
  window.addEventListener('hashchange', () => { void refresh(); if (location.hash === '#lab') void pollLab(); });
  setInterval(() => { if (!document.hidden && ['', '#ledger', '#connections'].includes(location.hash)) void refresh(); }, 2000);
  void refresh();
  if (location.hash === '#lab') void pollLab();
}
