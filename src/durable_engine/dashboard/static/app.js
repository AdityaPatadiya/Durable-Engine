import { initSidebar } from './panels.js';
import { initPlatform } from './platform.js';
import { initBusiness } from './business.js';
import { initAudit } from './audit.js';

const paths = {
  grid: '<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>',
  layers: '<path d="m12 3 10 5-10 5L2 8Z"/><path d="m2 12 10 5 10-5M2 16l10 5 10-5"/>',
  branch: '<rect x="2" y="8" width="5" height="8" rx="1.5"/><rect x="17" y="2" width="5" height="6" rx="1.5"/><rect x="17" y="16" width="5" height="6" rx="1.5"/><path d="M7 12h5m0-7v14m0-14h5m-5 14h5"/>',
  inbox: '<path d="m5 4-3 9v6a1 1 0 0 0 1 1h18a1 1 0 0 0 1-1v-6l-3-9Z"/><path d="M2 13h6l2 3h4l2-3h6"/>',
  book: '<path d="M12 5c-4-3-8-2-10-1v15c4-1 7-1 10 1 3-2 6-2 10-1V4c-4-1-7-1-10 1Zm0 0v15"/>',
  settings: '<path d="m9 3-1 3-3 1-2 4 2 2v3l3 3h3l2 2 4-2 1-3 3-1V9l-3-1-1-3-4-2-2 2Z"/><circle cx="12" cy="12" r="3"/>',
  chevrons: '<path d="m9 8 3-3 3 3m-6 8 3 3 3-3"/>',
  panel: '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M9 4v16"/>',
  help: '<circle cx="12" cy="12" r="9"/><path d="M9.5 9a2.5 2.5 0 1 1 4 2c-1.5 1-1.5 1-1.5 3m0 3h.01"/>',
  download: '<path d="M12 3v12m-4-4 4 4 4-4M4 16v4h16v-4"/>',
  upload: '<path d="M12 16V4m-4 4 4-4 4 4M4 16v4h16v-4"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  sparkles: '<path d="m12 3 2.5 6.5L21 12l-6.5 2.5L12 21l-2.5-6.5L3 12l6.5-2.5ZM4 2v4M2 4h4m14 14v4m-2-2h4"/>',
  'arrow-right': '<path d="M4 12h16m-6-6 6 6-6 6"/>',
  'arrow-up-right': '<path d="M6 18 18 6M6 6h12v12"/>',
  file: '<path d="M14 2H5v20h14V7Zm0 0v5h5M8 12h8m-8 4h6"/>',
  'check-circle': '<circle cx="12" cy="12" r="9"/><path d="m8 12 3 3 5-6"/>',
  activity: '<path d="M2 12h4l3-8 5 16 3-8h5"/>',
  alert: '<path d="m12 3 10 17H2Zm0 6v5m0 3h.01"/>',
  sliders: '<path d="M4 7h5m4 0h7M4 17h9m4 0h3"/><circle cx="11" cy="7" r="2"/><circle cx="15" cy="17" r="2"/>',
  lock: '<rect x="5" y="10" width="14" height="11" rx="2"/><path d="M8 10V7a4 4 0 0 1 8 0v3m-4 5v2"/>',
  stop: '<rect x="5" y="5" width="14" height="14" rx="2"/>',
  terminal: '<rect x="2" y="4" width="20" height="16" rx="2"/><path d="m6 9 3 3-3 3m6 0h5"/>',
  globe: '<circle cx="12" cy="12" r="9"/><ellipse cx="12" cy="12" rx="4" ry="9"/><path d="M3 12h18"/>',
  bolt: '<path d="m13 2-9 12h7l-1 8 10-13h-7Z"/>',
  queue: '<rect x="3" y="4" width="18" height="4" rx="1"/><rect x="3" y="10" width="18" height="4" rx="1"/><rect x="3" y="16" width="18" height="4" rx="1"/><path d="M6 6h.01M6 12h.01M6 18h.01"/>',
  database: '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 4 16 4 16 0V5M4 12c0 4 16 4 16 0"/>',
  search: '<circle cx="10" cy="10" r="6"/><path d="m15 15 6 6"/>',
  info: '<circle cx="12" cy="12" r="9"/><path d="M12 11v6m0-10h.01"/>',
  x: '<path d="m6 6 12 12M6 18 18 6"/>',
  flask: '<path d="M9 3h6m-5 0v6L4 19a1 1 0 0 0 1 2h14a1 1 0 0 0 1-2L14 9V3M7 15h10"/>',
  play: '<path d="m7 3 14 9-14 9Z"/>',
};
const icon = (name) => `<svg class="icon" viewBox="0 0 24 24" aria-hidden="true">${paths[name] || paths.file}</svg>`;
const $ = (selector) => document.querySelector(selector);
const escape = (value) => String(value ?? '').replace(/[&<>"']/g, (character) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[character]));
const number = (value) => new Intl.NumberFormat().format(value || 0);
const sinkStyle = {
  rest_api: { icon: 'globe', color: 'rest-color', description: 'Serialize records as JSON and deliver them through the REST adapter.' },
  grpc: { icon: 'bolt', color: 'grpc-color', description: 'Transform records into Protobuf messages for the gRPC adapter.' },
  message_queue: { icon: 'queue', color: 'mq-color', description: 'Convert records to XML and exercise the message queue adapter.' },
  wide_column_db: { icon: 'database', color: 'db-color', description: 'Encode records as Avro and exercise the wide-column database adapter.' },
};
const defaultDestinations = [
  { id: 'rest_api', name: 'REST API', format: 'json', rate: 50 },
  { id: 'grpc', name: 'gRPC service', format: 'protobuf', rate: 200 },
  { id: 'message_queue', name: 'Message queue', format: 'xml', rate: 500 },
  { id: 'wide_column_db', name: 'Wide-column database', format: 'avro', rate: 1000 },
];
const pageMeta = {
  home: ['Home', 'Invoices to check, decisions waiting and problems caught before payment.'],
  audit: ['Invoice audit', 'Check a purchase register for bills entered twice and GST problems before you pay.'],
  engine: ['Engine overview', 'Workflow runs, events and deliveries handled by the engine behind Parakh.'],
  activity: ['All activity', 'Inspect workflow runs, file batches, synchronization and individual deliveries.'],
  map: ['Integration map', 'Follow each connection from its source through the configured steps to its destination.'],
  explorer: ['Event explorer', 'Search the journal and follow an event through each route and receipt.'],
  workflows: ['Approval flows', 'The steps each invoice goes through: checks, approvals and posting to your accounts.'],
  approvals: ['Approvals', 'Invoices and requests waiting for your decision.'],
  cases: ['Orders', 'Follow each purchase order through its invoices, approvals and postings.'],
  documents: ['Invoices', 'Check each supplier invoice against the purchase order and the goods you received.'],
  applications: ['Integrations', 'Connect your accounting software, email and the other applications Parakh works with.'],
  synchronization: ['Two-way synchronization', 'Choose who owns each field, preview changes and review differences.'],
  routing: ['Event routing', 'Connect events to workflows and pipelines, import records and manage document checks.'],
  templates: ['Templates', 'Start with a working business flow and adapt it in the visual builder.'],
  ledger: ['Delivery ledger', 'Persist every event. Follow each destination. Recover with evidence.'],
  connections: ['Connections', 'Attach your software with an API, a client outbox, or an independent Kafka subscriber.'],
  lab: ['Failure lab', 'Run real crash and lost-response experiments in isolated local storage.'],
  overview: ['File fan-out', 'Run sample or uploaded files through the shared delivery journal with simulated receivers.'],
  runs: ['Pipeline runs', 'Every run, every outcome. Pick up where your data left off.'],
  destinations: ['Destinations', 'A different format for every destination. One engine for all of them.'],
  failures: ['Dead-letter queue', 'A closer look at the records that need a little attention.'],
  guide: ['Quick guide', 'From your first record to your first successful fan-out.'],
  settings: ['Settings', 'Make this workspace feel a little more like yours.'],
};
let preferences = { interval: 1000, workers: 4 };
try {
  const saved = JSON.parse(localStorage.getItem('durable-preferences') || '{}');
  if ([1000, 2000, 5000].includes(saved.interval)) preferences.interval = saved.interval;
  if ([1, 2, 4, 8, 16].includes(saved.workers)) preferences.workers = saved.workers;
} catch { /* Browser storage is optional. */ }
const state = { connected: false, current: null, history: [], destinations: defaultDestinations, selected: null, page: 'home', failures: [], failureRun: null, failureKey: '', failureLoading: false };
let pollTimer;
let toastTimer;
let submitting = false;
let topologyFrame;

document.querySelectorAll('[data-icon]').forEach((element) => { element.outerHTML = icon(element.dataset.icon); });

function toast(message) {
  $('#toast').textContent = message;
  $('#toast').hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { $('#toast').hidden = true; }, 4200);
}

async function api(path, options = {}) {
  const response = await fetch(path, {
    ...options,
    headers: { ...(options.body instanceof FormData ? {} : { 'Content-Type': 'application/json' }), ...(sessionStorage.getItem('durable-token') ? { Authorization: `Bearer ${sessionStorage.getItem('durable-token')}` } : {}), ...options.headers },
  });
  const result = await response.json();
  if (!response.ok) throw new Error(result.error || `Request failed (${response.status}).`);
  return result;
}

function runs() {
  const items = [...state.history];
  if (state.archived?.id === state.selected && !items.some(item => item.id === state.selected)) items.push(state.archived);
  if (state.current) {
    const index = items.findIndex((run) => run.id === state.current.id);
    if (index >= 0) items[index] = state.current;
    else items.unshift(state.current);
  }
  return items;
}

function selectedRun() {
  return runs().find((run) => run.id === state.selected) || state.current || state.history[0] || null;
}

function active() { return state.current && ['running', 'stopping'].includes(state.current.state); }

function badge(status) {
  const labels = { running: 'Running', stopping: 'Stopping', completed: 'Completed', stopped: 'Stopped', failed: 'Failed', interrupted: 'Interrupted', idle: 'Ready' };
  const tone = ['running', 'completed'].includes(status) ? 'success' : ['stopping', 'stopped', 'interrupted'].includes(status) ? 'warning' : status === 'failed' ? 'error' : 'neutral';
  return `<span class="badge badge-${tone}">${status === 'running' ? '<span class="tiny-dot green"></span>' : ''}${labels[status] || escape(status)}</span>`;
}

function destinationIcon(sink) {
  const style = sinkStyle[sink.id];
  return `<span class="node-icon ${style.color}">${icon(style.icon)}</span>`;
}

function destinationRows(sinks) {
  return sinks.map((sink) => `<tr><td><div class="destination-name">${destinationIcon(sink)}${escape(sink.name)}</div></td><td><span class="format-tag">${escape(sink.format.toUpperCase())}</span></td><td>${sink.circuit === 'open' ? '<span class="badge badge-warning">Circuit open</span>' : `<span class="badge badge-neutral">${selectedRun() ? 'Mock' : 'Ready'}</span>`}</td><td class="success-number">${number(sink.success)}</td><td class="${sink.failure ? 'failure-number' : ''}">${number(sink.failure)}</td><td>${number(sink.queue_size)}</td><td><button class="icon-button" data-destination="${sink.id}" aria-label="Inspect ${escape(sink.name)}">${icon('arrow-up-right')}</button></td></tr>`).join('');
}

function chart(run) {
  const svg = $('#activity-chart');
  const width = Math.max(200, $('#chart-wrap').clientWidth || 700);
  const right = width - 10;
  svg.setAttribute('viewBox', `0 0 ${width} 190`);
  const samples = run?.samples || [];
  $('#chart-empty').hidden = samples.length > 0;
  const max = Math.max(4, ...samples.map((sample) => sample.processed));
  let markup = '<defs><linearGradient id="chart-fill" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#92b77d" stop-opacity=".19"/><stop offset="100%" stop-color="#92b77d" stop-opacity=".01"/></linearGradient></defs>';
  for (let row = 0; row < 5; row++) {
    const y = 15 + row * 37;
    markup += `<line x1="30" y1="${y}" x2="${right}" y2="${y}" stroke="#edf0eb" stroke-dasharray="3 5"/><text x="0" y="${y + 3}">${Math.round(max * (1 - row / 4))}</text>`;
  }
  if (samples.length) {
    const timeline = [{ time: 0, success: 0, failure: 0 }, ...samples];
    const end = Math.max(0.1, timeline.at(-1).time);
    const line = (key) => timeline.map((sample, i) => `${i ? 'L' : 'M'}${(30 + sample.time / end * (right - 30)).toFixed(1)},${(163 - sample[key] / max * 148).toFixed(1)}`).join(' ');
    const successPath = line('success');
    markup += `<path d="${successPath} L${right},163 L30,163 Z" fill="url(#chart-fill)"/><path d="${successPath}" fill="none" stroke="#83a96e" stroke-width="2" stroke-linejoin="round"/><path d="${line('failure')}" fill="none" stroke="#c59b65" stroke-width="1.7" stroke-linejoin="round"/>`;
  }
  svg.innerHTML = markup;
  $('#chart-end').textContent = run ? `${run.elapsed.toFixed(1)}s` : '—';
}

function drawTopology() {
  const canvas = $('#topology').getBoundingClientRect();
  if (!canvas.width) return;
  const svg = $('.topology-lines');
  svg.setAttribute('viewBox', `0 0 ${canvas.width} ${canvas.height}`);
  const mobile = window.matchMedia('(max-width: 700px)').matches;
  const point = (element, outgoing) => {
    const rect = element.getBoundingClientRect();
    return mobile
      ? { x: rect.left + rect.width / 2 - canvas.left, y: (outgoing ? rect.bottom : rect.top) - canvas.top }
      : { x: (outgoing ? rect.right : rect.left) - canvas.left, y: rect.top + rect.height / 2 - canvas.top };
  };
  const connection = (from, to) => {
    const middle = mobile ? (from.y + to.y) / 2 : (from.x + to.x) / 2;
    const curve = mobile
      ? `${from.x},${middle} ${to.x},${middle}`
      : `${middle},${from.y} ${middle},${to.y}`;
    return `<path d="M${from.x},${from.y} C${curve} ${to.x},${to.y}"/>`;
  };
  const engine = $('.engine-node');
  svg.innerHTML = connection(point($('.source-node'), true), point(engine, false))
    + [...document.querySelectorAll('.destination-node')].map((node) => connection(point(engine, true), point(node, false))).join('');
}

function renderOverview() {
  const run = selectedRun();
  const sinks = run?.sinks || state.destinations;
  $('#metric-ingested').innerHTML = `${number(run?.ingested)}<span class="metric-unit">records</span>`;
  $('#metric-success').innerHTML = `${number(run?.success)}<span class="metric-unit">deliveries</span>`;
  $('#metric-throughput').innerHTML = `${number(Math.round(run?.throughput || 0))}<span class="metric-unit">/ sec</span>`;
  $('#metric-failure').innerHTML = `${number(run?.failure)}<span class="metric-unit">deliveries</span>`;
  $('#ingested-note').textContent = run ? `From ${run.source_name}` : 'Waiting for your first run';
  $('#success-note').textContent = run?.success_rate != null ? `${run.success_rate}% successful delivery` : 'Across all destinations';
  $('#failure-note').textContent = run?.failure ? 'View records in dead-letter queue' : 'Saved for inspection';
  $('#pipeline-state').outerHTML = run ? badge(run.state).replace('class="', 'id="pipeline-state" class="') : '<span class="badge badge-neutral" id="pipeline-state">Ready to run</span>';
  $('#topology').classList.toggle('running', run?.state === 'running');
  $('#batch-events').hidden = !run?.durable;
  $('#batch-events').dataset.key = run?.id || '';
  $('#topology-caption').textContent = run ? run.name : 'Ready when you are';
  $('#source-node-name').textContent = run ? (run.source === 'upload' ? 'Uploaded file' : `Sample ${run.source === 'fixed_width' ? 'fixed-width' : run.source.toUpperCase()}`) : 'Sample CSV';
  $('#source-node-meta').textContent = run ? `${run.source_name} · ${number(run.total_records)} records` : 'File source · 10 records';
  $('#destination-nodes').innerHTML = sinks.map((sink) => `<button class="destination-node node" data-destination="${sink.id}">${destinationIcon(sink)}<div><strong>${escape(sink.name)}</strong><span>${run ? `${number(sink.success)} delivered · ${number(sink.failure)} failed` : 'Mock destination'}</span></div><span class="node-format">${escape(sink.format.toUpperCase())}</span></button>`).join('');
  cancelAnimationFrame(topologyFrame);
  topologyFrame = requestAnimationFrame(drawTopology);
  const statusText = {
    running: ['Pipeline is running', `${number(run?.processed)} of ${number(run?.expected_deliveries)} deliveries processed`],
    stopping: ['Draining queued records', 'The engine will stop once queued work is finished.'],
    completed: ['Pipeline completed', `${number(run?.processed)} deliveries across ${sinks.length} destinations.`],
    stopped: ['Pipeline stopped', 'Queued records were drained before stopping.'],
    failed: ['Pipeline failed', run?.error || 'Inspect the activity feed for details.'],
    interrupted: ['Run interrupted', 'The dashboard stopped before this run finished.'],
  };
  const labels = statusText[run?.state] || ['No active pipeline', 'Create a run to see your data flow.'];
  $('#run-status-title').textContent = labels[0];
  $('#run-status-subtitle').textContent = labels[1];
  $('#run-duration').textContent = run ? `${run.elapsed.toFixed(2)}s` : '—';
  $('#stop-button').hidden = !active() || run?.id !== state.current.id;
  $('#stop-button').disabled = state.current?.state === 'stopping';
  $('#destination-count').textContent = sinks.length;
  $('#overview-destinations').innerHTML = destinationRows(sinks);
  if (run?.events.length) {
    $('#event-list').innerHTML = [...run.events].reverse().map((event) => `<div class="event ${escape(event.level)}"><span class="event-icon">${icon(event.level === 'warning' || event.level === 'error' ? 'alert' : event.level === 'success' ? 'check-circle' : 'activity')}</span><div><p>${escape(event.message)}</p><time datetime="${escape(event.time)}">${new Date(event.time).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })}</time></div></div>`).join('');
  }
  chart(run);
}

function renderRuns() {
  const query = $('#run-search').value.toLowerCase();
  const items = runs().filter((run) => `${run.name} ${run.source_name} ${run.state}`.toLowerCase().includes(query));
  $('#runs-empty').hidden = items.length > 0;
  $('#runs-empty h3').textContent = query ? 'No matching runs' : 'A fresh start';
  $('#runs-empty p').textContent = query ? 'Try another name, source, or status.' : 'Your pipeline runs will be saved here.';
  $('#runs-table').innerHTML = items.map((run) => `<tr><td><strong>${escape(run.name)}</strong><div class="mono" style="margin-top:5px">${run.id.slice(0, 8)}</div></td><td>${escape(run.source_name)}</td><td>${badge(run.state)}</td><td>${number(run.ingested)}</td><td><span class="success-number">${number(run.success)}</span> / <span class="${run.failure ? 'failure-number' : ''}">${number(run.failure)}</span></td><td>${escape(new Date(run.started_at).toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' }))}</td><td><button class="text-button" data-run="${run.id}">Inspect ${icon('arrow-right')}</button></td></tr>`).join('');
}

function renderDestinations() {
  const run = selectedRun();
  const sinks = run?.sinks || state.destinations;
  $('#destination-cards').innerHTML = sinks.map((sink) => `<article class="panel destination-card"><div class="destination-card-heading">${destinationIcon(sink)}<div><h2>${escape(sink.name)}</h2><p>${escape(sink.format.toUpperCase())} transformation</p></div><span class="badge badge-neutral">Mock</span></div><p>${sinkStyle[sink.id].description}</p><div class="destination-card-stats"><div><span>Successful</span><strong>${number(sink.success)}</strong></div><div><span>Failed</span><strong>${number(sink.failure)}</strong></div><div><span>Queue depth</span><strong>${number(sink.queue_size)}</strong></div></div></article>`).join('');
}

async function renderFailures(force = false) {
  const items = runs();
  const select = $('#failure-run');
  const chosen = state.failureRun || selectedRun()?.id || items[0]?.id;
  const optionsKey = items.map((run) => run.id).join(',');
  if (select.dataset.options !== optionsKey) {
    select.innerHTML = items.length ? items.map((run) => `<option value="${run.id}">${escape(run.name)} · ${run.id.slice(0, 6)}</option>`).join('') : '<option>No runs yet</option>';
    select.dataset.options = optionsKey;
  }
  if (chosen) select.value = chosen;
  const selected = items.find((run) => run.id === chosen);
  $('#failure-count').textContent = number(selected?.failure);
  const key = `${chosen}:${selected?.failure || 0}:${selected?.state}`;
  if (!chosen || !selected) return;
  if ((!force && state.failureKey === key) || state.failureLoading) return;
  state.failureLoading = true;
  try {
    const result = await api(`/api/runs/${chosen}/failures`);
    // A late response must not replace a different run's selected records.
    if ((state.failureRun || selectedRun()?.id) !== chosen) return;
    state.failures = result.records;
    state.failureKey = key;
    $('#failures-empty').hidden = result.records.length > 0;
    $('#failures-table').innerHTML = result.records.map((record, index) => `<tr><td class="mono">${escape(record.record_id.slice(0, 12))}…</td><td>${escape(state.destinations.find((sink) => sink.id === record.error_metadata?.sink)?.name || record.error_metadata?.sink || 'Unknown')}</td><td style="max-width:330px;overflow:hidden;text-overflow:ellipsis">${escape(record.error_metadata?.error || 'Delivery failed')}</td><td>${number(record.error_metadata?.attempts)}</td><td><button class="text-button" data-record="${index}">Inspect ${icon('arrow-right')}</button>${record.delivery_id ? `<button class="text-button" data-inspect-delivery="${escape(record.delivery_id)}">Attempts</button>` : ''}</td></tr>`).join('');
  } catch (error) {
    toast(error.message);
  } finally {
    state.failureLoading = false;
  }
}

function render() {
  const count = runs().length;
  $('#run-count').textContent = count;
  $('#dlq-count').textContent = number(runs().reduce((sum, run) => sum + run.failure, 0));
  $('#new-run-button').disabled = !state.connected || !!active();
  $('#sample-run-button').disabled = !state.connected || !!active() || submitting;
  $('#submit-run').disabled = !state.connected || !!active() || submitting;
  $('#export-button').disabled = !selectedRun();
  renderOverview();
  renderRuns();
  renderDestinations();
  if (state.page === 'failures') void renderFailures();
}

async function refresh() {
  if (window.businessRole && window.businessRole !== 'admin') return;
  try {
    const result = await api('/api/status');
    Object.assign(state, { connected: true, current: result.current, history: result.history, destinations: result.destinations });
    $('#engine-version').textContent = result.version;
    $('#connection-pill').innerHTML = '<span class="status-dot"></span>Connected';
    $('#connection-pill').classList.remove('offline');
  } catch {
    state.connected = false;
    $('#connection-pill').innerHTML = '<span class="status-dot"></span>Disconnected';
    $('#connection-pill').classList.add('offline');
  }
  render();
  clearTimeout(pollTimer);
  pollTimer = setTimeout(refresh, preferences.interval);
}

function navigate() {
  const page = location.hash.slice(1);
  state.page = Object.hasOwn(pageMeta, page) ? page : 'home';
  const [title, description] = pageMeta[state.page];
  $('#page-title').textContent = title;
  document.body.dataset.view = state.page;
  $('#breadcrumb-page').textContent = title;
  $('#page-description').textContent = description;
  document.title = `${title} · Parakh`;
  document.querySelectorAll('.page-section').forEach((section) => { section.hidden = section.id !== `page-${state.page}`; });
  document.querySelectorAll('.nav-link').forEach((link) => { link.classList.toggle('active', link.dataset.page === state.page); link.setAttribute('aria-current', link.dataset.page === state.page ? 'page' : 'false'); });
  document.querySelector('.heading-actions').hidden = ['home', 'audit', 'engine', 'map', 'activity', 'explorer', 'ledger', 'connections', 'lab', 'workflows', 'approvals', 'cases', 'documents', 'applications', 'synchronization', 'routing', 'templates', 'settings'].includes(state.page);
  render();
}

function openRunDialog() {
  if (active()) { toast('Wait for the current run to finish, or stop it first.'); return; }
  $('#run-form').reset();
  $('#run-workers').value = preferences.workers;
  $('#upload-field').hidden = true;
  $('#upload-label').textContent = 'Choose a CSV or JSONL file';
  $('#run-form-error').hidden = true;
  $('#run-dialog').showModal();
  $('#pipeline-name').focus();
  $('#pipeline-name').select();
}

async function startRun(payload) {
  submitting = true;
  render();
  try {
    const run = await api('/api/runs', { method: 'POST', body: JSON.stringify(payload) });
    state.current = run;
    state.selected = run.id;
    state.failureRun = null;
    $('#run-dialog').close();
    location.hash = 'overview';
    toast('Pipeline started. Follow its progress below.');
    await refresh();
  } finally {
    submitting = false;
    render();
  }
}

$('#sink-choices').innerHTML = defaultDestinations.map((sink) => `<label class="sink-choice"><input type="checkbox" name="sink" value="${sink.id}" checked>${escape(sink.name)}<span class="format-tag">${sink.format.toUpperCase()}</span></label>`).join('');
function setEngineConsole(on) {
  document.body.classList.toggle('show-engine', on);
  $('#engine-console').checked = on;
}
try { setEngineConsole(localStorage.getItem('parakh-engine-console') === '1'); } catch { setEngineConsole(false); }
$('#engine-console').addEventListener('change', (event) => {
  setEngineConsole(event.target.checked);
  try { localStorage.setItem('parakh-engine-console', event.target.checked ? '1' : '0'); } catch { /* Browser storage is optional. */ }
  toast(event.target.checked ? 'Engine console shown in the sidebar.' : 'Engine console hidden.');
});
$('#refresh-interval').value = preferences.interval;
$('#default-workers').value = preferences.workers;
$('#new-run-button').addEventListener('click', openRunDialog);
$('#topology-configure').addEventListener('click', openRunDialog);
$('#sample-run-button').addEventListener('click', async () => {
  try { await startRun({ name: 'Sample fan-out', workers: preferences.workers }); }
  catch (error) { toast(error.message); }
});
$('#source-select').addEventListener('change', (event) => { $('#upload-field').hidden = event.target.value !== 'upload'; });
$('#source-file').addEventListener('change', (event) => { $('#upload-label').textContent = event.target.files[0]?.name || 'Choose a CSV or JSONL file'; });
$('#run-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  $('#run-form-error').hidden = true;
  try {
    const sinks = [...document.querySelectorAll('input[name="sink"]:checked')].map((input) => input.value);
    if (!sinks.length) throw new Error('Choose at least one destination.');
    const payload = {
      name: $('#pipeline-name').value.trim(), source: $('#source-select').value, sinks,
      workers: Number($('#run-workers').value), batch_size: Number($('#run-batch').value),
      retries: Number($('#run-retries').value), error_rate: Number($('#run-errors').value),
    };
    if (!payload.name) throw new Error('Give this pipeline a name.');
    if (payload.source === 'upload') {
      const file = $('#source-file').files[0];
      if (!file) throw new Error('Choose a CSV or JSONL file first.');
      if (file.size > 2 * 1024 * 1024) throw new Error('Choose a file smaller than 2 MB.');
      if (!/\.(csv|jsonl|ndjson)$/i.test(file.name)) throw new Error('Choose a .csv, .jsonl, or .ndjson file.');
      payload.content = await file.text();
      payload.file_name = file.name;
      payload.file_format = /\.csv$/i.test(file.name) ? 'csv' : 'jsonl';
    }
    await startRun(payload);
  } catch (error) {
    $('#run-form-error').textContent = error.message;
    $('#run-form-error').hidden = false;
  }
});
$('#stop-button').addEventListener('click', async () => {
  try {
    state.current = await api('/api/stop', { method: 'POST', body: '{}' });
    render();
    toast('Stop requested. Queued records will finish processing.');
  } catch (error) { toast(error.message); }
});
$('#run-search').addEventListener('input', renderRuns);
$('#view-destinations').addEventListener('click', () => { location.hash = 'destinations'; });
$('#help-button').addEventListener('click', () => { location.hash = 'guide'; });
$('#failure-run').addEventListener('change', (event) => {
  state.failureRun = event.target.value;
  state.failureKey = '';
  void renderFailures(true);
});
$('#settings-form').addEventListener('submit', (event) => {
  event.preventDefault();
  preferences = { interval: Number($('#refresh-interval').value), workers: Number($('#default-workers').value) };
  try { localStorage.setItem('durable-preferences', JSON.stringify(preferences)); }
  catch { toast('Preferences applied for this session; browser storage is unavailable.'); return; }
  toast('Workspace preferences saved.');
  clearTimeout(pollTimer);
  pollTimer = setTimeout(refresh, preferences.interval);
});
$('#export-button').addEventListener('click', () => {
  const run = selectedRun();
  if (!run) return;
  const url = URL.createObjectURL(new Blob([JSON.stringify(run, null, 2)], { type: 'application/json' }));
  const anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = `durable-run-${run.id.slice(0, 8)}.json`;
  anchor.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
  toast('Run report exported.');
});
document.addEventListener('click', async (event) => {
  const button = event.target.closest('button');
  if (!button) return;
  if (button.dataset.close) document.getElementById(button.dataset.close).close();
  if (button.dataset.action === 'new-run') openRunDialog();
  if (button.dataset.run) {
    const id = button.dataset.run;
    try {
      if (!state.history.some(item => item.id === id) && state.current?.id !== id) {
        state.archived = await api('/api/runs/' + encodeURIComponent(id));
      }
      state.selected = id;
      state.failureRun = null;
      location.hash = 'overview';
      render();
    } catch (error) { toast(error.message); }
  }
  if (button.dataset.destination) {
    const run = selectedRun();
    const sink = (run?.sinks || state.destinations).find((item) => item.id === button.dataset.destination);
    $('#record-json').textContent = JSON.stringify({ ...sink, mode: 'mock', run: run?.name || 'No run selected' }, null, 2);
    $('#record-dialog').showModal();
  }
  if (button.dataset.record !== undefined) {
    $('#record-json').textContent = JSON.stringify(state.failures[Number(button.dataset.record)], null, 2);
    $('#record-dialog').showModal();
  }
});
window.addEventListener('hashchange', navigate);
window.addEventListener('online', () => { clearTimeout(pollTimer); void refresh(); });
initSidebar();
new ResizeObserver(() => {
  cancelAnimationFrame(topologyFrame);
  topologyFrame = requestAnimationFrame(() => { drawTopology(); chart(selectedRun()); });
}).observe($('.main-shell'));
initPlatform({ api, toast, escape, icon });
initBusiness({ api, toast, escape, icon });
initAudit({ api, toast, escape, icon });
navigate();
void refresh();
