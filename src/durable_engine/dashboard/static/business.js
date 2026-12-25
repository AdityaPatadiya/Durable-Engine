import { invoiceExchange } from "./invoice-exchange.js";
import { partnerServicesView } from "./partner-services.js";
import { intelligenceView } from "./intelligence.js";
import { payablesView } from "./payables.js";
import { workspaceView } from "./workspace.js";
import { routingPage } from "./routing.js";
import { createWorkflowBuilder } from "./workflow-builder.js";

export function initBusiness({ api, toast, escape: esc, icon }) {
  const $ = (selector) => document.querySelector(selector);
  const base = "/v1/business";
  const pages = [
    "home",
    "map",
    "explorer",
    "activity",
    "workflows",
    "approvals",
    "cases",
    "documents",
    "applications",
    "synchronization",
    "routing",
    "templates",
  ];
  const state = {
    identity: null,
    summary: null,
    catalog: {},
    templates: [],
    example: {},
    workflows: [],
    apps: [],
    cases: [],
    approvals: [],
    documents: [],
    syncs: [],
    editing: false,
    modal: null,
    selectedRun: null,
    selectedCase: null,
    selectedSync: null,
  };
  let refreshing = false;
  const json = (body, method = "POST") => ({
    method,
    body: JSON.stringify(body),
  });
  const pretty = (value) => JSON.stringify(value, null, 2);
  const clone = (value) => structuredClone(value);
  const human = (value) =>
    String(value || "")
      .replaceAll("_", " ")
      .replaceAll(".", " · ");
  const badge = (value) =>
    `<span class="business-state business-${esc(value)}">${esc(human(value))}</span>`;
  const date = (value) => new Date(value * 1000).toLocaleString();
  const canEdit = () => state.identity?.role === "admin";
  const field = (label, input) =>
    `<label class="field-label">${label}${input}</label>`;
  const options = (items, value) =>
    items
      .map(
        ([key, label]) =>
          `<option value="${esc(key)}" ${String(key) === String(value) ? "selected" : ""}>${esc(label)}</option>`,
      )
      .join("");
  const input = (id, value = "", type = "text", extra = "") =>
    `<input id="${id}" type="${type}" value="${esc(value)}" ${extra}>`;
  const parse = (value) =>
    value === "true"
      ? true
      : value === "false"
        ? false
        : value !== "" && Number.isFinite(Number(value))
          ? Number(value)
          : value;
  const empty = (title, text, button = "") =>
    `<div class="business-empty">${icon("layers")}<h3>${title}</h3><p>${text}</p>${button}</div>`;
  const button = (label, attrs = "", kind = "secondary") =>
    `<button class="button button-${kind}" ${attrs}>${label}</button>`;
  const request = async (path, opts) => api(base + path, opts);
  function dialog(title, html, wide = false, id = "business-dialog") {
    $("#" + id)?.remove();
    if (id === "business-dialog") state.modal = null;
    const element = document.createElement("dialog");
    element.id = id;
    element.className =
      "business-dialog" + (wide ? " business-dialog-wide" : "");
    element.innerHTML = `<div class="dialog-header"><div><span class="eyebrow">BUSINESS WORKSPACE</span><h2>${esc(title)}</h2></div><button type="button" class="icon-button" data-close="${id}" aria-label="Close ${esc(title)}">${icon("x")}</button></div><div class="business-dialog-body">${html}</div>`;
    document.body.append(element);
    element.showModal();
    return element;
  }
  function errorIn(panel, error) {
    let element = panel.querySelector(".business-form-error");
    if (!element) {
      element = document.createElement("p");
      element.className = "form-error business-form-error";
      element.role = "alert";
      panel.querySelector(".business-dialog-body").append(element);
    }
    element.textContent = error.message || String(error);
  }
  async function download(path, filename) {
    const token = sessionStorage.getItem("durable-token");
    const response = await fetch(base + path, {
      headers: token ? { Authorization: "Bearer " + token } : {},
    });
    if (!response.ok) throw new Error("Document download was rejected");
    const url = URL.createObjectURL(await response.blob()),
      anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = filename;
    anchor.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  function tools(html) {
    return `<div class="business-toolbar"><p class="account-note">${esc(state.identity?.name || state.identity?.id || "Local workspace")} · ${esc(state.identity?.role || "")}</p><div class="business-toolbar-actions">${html}</div></div>`;
  }
  function counts() {
    const s = state.summary || {};
    return `<div class="metric-grid business-metrics">${[
      ["Business cases", s.cases || 0, "One view across your applications"],
      ["Workflow runs", s.runs || 0, "Dependent steps and business decisions"],
      [
        "Waiting for approval",
        s.pending_approvals || 0,
        "Assigned to your role",
      ],
      [
        "Documents to review",
        s.documents_for_review || 0,
        "Extracted fields awaiting a person",
      ],
    ]
      .map(
        ([title, value, note]) =>
          `<article class="metric-card"><div class="metric-label">${title}</div><div class="metric-value">${value}</div><p>${note}</p></article>`,
      )
      .join("")}</div>`;
  }
  function renderWorkflows() {
    if (state.editing) return;
    $("#page-workflows").innerHTML =
      tools(
        `${canEdit() ? button(icon("plus") + "New workflow", 'data-business="new-workflow"', "primary") : ""}${button("Browse templates", 'data-business="templates"')}`,
      ) +
      counts() +
      `<div class="business-card-grid">${state.workflows.map((w) => `<article class="panel business-card"><div class="card-heading">${icon("branch")}${badge(w.enabled ? "enabled" : "disabled")}</div><h2>${esc(w.name)}</h2><p>${esc(w.description || "Your connected business process.")}</p><div class="card-meta"><span>${w.steps.length} steps</span><span>Revision ${w.revision}</span><span>${w.trigger ? "Automatic + manual" : "Manual start"}</span></div><div class="card-actions">${button("Run workflow", `data-run-workflow="${esc(w.id)}"`, "primary")}${button(canEdit() ? "Open builder" : "View steps", `data-edit-workflow="${esc(w.id)}"`)}</div></article>`).join("")}</div>` +
      (!state.workflows.length
        ? empty(
            "Start with a useful business flow",
            "Install an order, shipment, security-ticket or supplier-invoice template, then open its connected blocks.",
            button("Choose a template", 'data-business="templates"', "primary"),
          )
        : "") +
      `<section class="panel business-runs"><div class="panel-header"><div><h2>Recent workflow runs</h2><p>Open a run to see the decisions and results passed between steps.</p></div></div><div class="table-scroll"><table><thead><tr><th>Workflow</th><th>State</th><th>Started</th><th></th></tr></thead><tbody>${(state.summary?.runs_recent || []).map((run) => `<tr><td>${esc(state.workflows.find((w) => w.id === run.workflow)?.name || run.workflow)}</td><td>${badge(run.state)}</td><td>${esc(date(run.created))}</td><td>${button("Inspect", `data-run-detail="${esc(run.id)}"`)}</td></tr>`).join("")}</tbody></table></div></section>`;
  }
  function renderApprovals() {
    $("#page-approvals").innerHTML =
      tools(button("Refresh inbox", 'data-business="refresh"')) +
      `<div class="business-card-grid">${state.approvals.map((a) => `<article class="panel business-card"><div class="card-heading">${icon("check-circle")}${badge(a.state)}</div><h2>${esc(a.title)}</h2><p>${esc(a.case_title)}</p><div class="card-meta"><span>Reviewer: ${esc(a.reviewer_role)}</span><span>${esc(date(a.created))}</span></div><div class="card-actions">${button("Review proposal", `data-approval="${esc(a.id)}"`, "primary")}${button("Open case", `data-case="${esc(a.case_id)}"`)}</div></article>`).join("")}</div>` +
      (!state.approvals.length
        ? empty(
            "Your approval inbox is clear",
            "Business proposals assigned to your role will appear here before their next action runs.",
          )
        : "");
  }
  function renderCases() {
    $("#page-cases").innerHTML =
      tools(
        `<label class="search-field">${icon("search")}<input id="case-search" type="search" placeholder="Order, pallet, incident…" aria-label="Find a business case"></label>`,
      ) +
      `<section class="panel"><div class="panel-header"><div><h2>Cross-application cases</h2><p>Events, approvals, documents and application results grouped by business reference.</p></div></div><div class="table-scroll"><table><thead><tr><th>Reference</th><th>Case</th><th>Category</th><th>State</th><th>Updated</th><th></th></tr></thead><tbody id="business-cases-body">${caseRows(state.cases)}</tbody></table></div>${!state.cases.length ? empty("No business cases yet", "Start a workflow or attach an event-triggered template to create the first case.") : ""}</section>`;
    $("#case-search").oninput = (event) => {
      const query = event.target.value.toLowerCase();
      $("#business-cases-body").innerHTML = caseRows(
        state.cases.filter((c) =>
          (c.title + " " + c.external_key + " " + c.category)
            .toLowerCase()
            .includes(query),
        ),
      );
    };
  }
  function caseRows(cases) {
    return cases
      .map(
        (c) =>
          `<tr><td><strong>${esc(c.external_key)}</strong></td><td>${esc(c.title)}<small class="row-secondary">${esc(c.partner_id || "Internal workflow")}</small></td><td>${esc(c.category)}</td><td>${badge(c.state)}</td><td>${esc(date(c.updated))}</td><td>${button("Open", `data-case="${esc(c.id)}"`)}</td></tr>`,
      )
      .join("");
  }
  function renderDocuments() {
    $("#page-documents").innerHTML =
      tools(
        `${state.example.po_number ? button("Sample invoice · " + esc(state.example.po_number), 'data-business="sample-invoice"') : ""}${canEdit() ? button("Invoice exchange", 'data-exchange="all"') : ""}${button("Purchase orders", 'data-business="purchase-orders"')}${button("Upload document", 'data-business="upload"', "primary")}`,
      ) +
      intelligence.overview() +
      payables.overview() +
      workspace.documents() +
      `<section class="panel"><div class="table-scroll"><table><thead><tr><th>Document</th><th>Partner</th><th>Reference</th><th>Match</th><th>Review</th><th></th></tr></thead><tbody>${state.documents.map((d) => `<tr><td><strong>${esc(d.filename)}</strong><small class="row-secondary">${esc(date(d.created))}</small>${intelligence.labels(d.validation)}${d.actor?.startsWith("email:") ? badge("email") : ""}</td><td>${esc(d.partner_id)}</td><td>${esc(d.validation.reference || d.extracted.po_number || "Needs review")}</td><td>${badge(d.state === "superseded" ? "superseded" : d.validation.duplicates?.length ? "possible_duplicate" : d.validation.valid ? "matched" : "needs_review")}</td><td>${badge(d.state)}</td><td>${button(d.state === "needs_review" ? "Review" : "Inspect", `data-document="${esc(d.id)}"`)}${payables.versionsButton(d.id)}</td></tr>`).join("")}</tbody></table></div>${!state.documents.length ? empty("Request a partner document", "Start the supplier-invoice template, then upload through the workspace or partner portal.", button("Invoice workflow", 'data-template-run="supplier-invoice"', "primary")) : ""}</section>`;
  }
  function renderApps() {
    $("#page-applications").innerHTML =
      tools(
        canEdit()
          ? button(
              icon("plus") + "Connect application",
              'data-business="new-application"',
              "primary",
            )
          : "",
      ) +
      `<div class="business-card-grid">${state.apps.map((app) => `<article class="panel business-card"><div class="card-heading">${icon("globe")}${badge(app.kind === "local" ? "local_application" : "http_configured")}</div><h2>${esc(app.name)}</h2><p>${esc(state.catalog[app.profile]?.description || app.profile)}</p><div class="card-meta"><span>${esc(state.catalog[app.profile]?.name || app.profile)}</span><span>Revision ${app.revision}</span></div>${app.kind === "http" ? `<p class="connection-url">${esc(app.base_url)}</p>` : '<p class="footnote">Persistent local application data. External messages are not sent by these local examples.</p>'}<div class="card-actions">${app.kind === "local" ? button("Open records", `data-app-records="${esc(app.id)}"`, "primary") : ""}${canEdit() ? button("Configure", `data-app-edit="${esc(app.id)}"`) : ""}</div></article>`).join("")}</div>`;
  }
  function renderSync() {
    $("#page-synchronization").innerHTML =
      tools(
        canEdit()
          ? button(
              icon("plus") + "New synchronization",
              'data-business="new-sync"',
              "primary",
            )
          : "",
      ) +
      `<div class="business-card-grid">${state.syncs.map((s) => `<article class="panel business-card"><div class="card-heading">${icon("activity")}${badge(s.enabled ? "enabled" : "disabled")}</div><h2>${esc(s.name)}</h2><div class="sync-pair"><span>${esc(state.apps.find((a) => a.id === s.left_connection)?.name || s.left_connection)}<small>${esc(s.left_collection)}</small></span><span>⇄</span><span>${esc(state.apps.find((a) => a.id === s.right_connection)?.name || s.right_connection)}<small>${esc(s.right_collection)}</small></span></div><p>${s.fields.length} field ownership rules · ${s.interval_seconds ? "every " + s.interval_seconds + " seconds" : "manual preview and apply"}</p><div class="ownership-list">${s.fields.map((f) => `<span>${esc(f.left)} / ${esc(f.right)}<strong>${f.owner === "manual" ? "Human review" : f.owner === "left" ? "Left owns" : "Right owns"}</strong></span>`).join("")}</div><div class="card-actions">${button("Preview changes", `data-sync-preview="${esc(s.id)}"`, "primary")}${canEdit() ? button("Configure", `data-sync-edit="${esc(s.id)}"`) : ""}</div></article>`).join("")}</div>` +
      (!state.syncs.length
        ? empty(
            "Keep two applications in agreement",
            "Choose which application owns each field. Preview writes before applying them.",
            button(
              "Install stock sync template",
              'data-install-template="warehouse-storefront"',
              "primary",
            ),
          )
        : "") +
      `<section class="panel business-runs"><div class="panel-header"><h2>Recent synchronizations</h2></div><div class="table-scroll"><table><thead><tr><th>Configuration</th><th>State</th><th>Started</th><th></th></tr></thead><tbody>${(state.summary?.sync_runs_recent || []).map((run) => `<tr><td>${esc(run.config_id)}</td><td>${badge(run.state)}</td><td>${esc(date(run.created))}</td><td>${button("Inspect", `data-sync-detail="${esc(run.id)}"`)}</td></tr>`).join("")}</tbody></table></div></section>`;
  }
  function renderTemplates() {
    const save =
      canEdit() && state.workflows.length
        ? button(
            "Save workflow as template",
            'data-business="publish-template"',
            "primary",
          )
        : "";
    $("#page-templates").innerHTML =
      tools(save) +
      `<div class="business-card-grid">${state.templates
        .map((t) => {
          const installed = (
            t.kind === "sync" ? state.syncs : state.workflows
          ).some((item) => item.id === t.id);
          return `<article class="panel business-card">
          <div class="card-heading">${icon(t.kind === "sync" ? "activity" : "branch")}<span class="step-kind">${t.source === "workspace" ? "Workspace" : "Starter"} · ${esc(t.kind)}</span></div>
          <h2>${esc(t.name)}</h2><p>${esc(t.description)}</p>
          <div class="card-actions">${canEdit() ? button(installed ? "Reinstall template" : "Use template", `data-install-template="${esc(t.id)}"`, "primary") : ""}</div>
        </article>`;
        })
        .join(
          "",
        )}</div><section class="panel business-card"><h2>Using your own data</h2><p>Choose an application when installing a template. Run a workflow with saved records or enter your own values. Local connectors keep results in this workspace.${state.example.po_number ? " Starter inputs and example products are fictional." : ""}</p></section>`;
  }
  function publishTemplate() {
    const workflows = [...state.workflows];
    const panel = dialog(
      "Save workflow as template",
      `<form id="publish-template-form">
      ${field("Saved workflow", `<select id="template-source">${options(workflows.map((w) => [w.id, w.name + " · revision " + w.revision]))}</select>`)}
      ${field("Template name", input("template-name", "", "text", 'required maxlength="100"'))}
      ${field("New template and workflow ID", input("template-id", "", "text", 'required pattern="[a-z][a-z0-9_\\-]{0,63}" placeholder="trade-orders"'))}
      <p class="footnote">The template copies the saved steps, application references and input defaults. Check that these are safe to share in this workspace. Automatic triggers are left off to avoid duplicate runs.</p>
      <button class="button button-primary" type="submit">Save template</button>
    </form>`,
    );
    panel.querySelector("form").onsubmit = async (event) => {
      event.preventDefault();
      const source = workflows.find(
        (w) => w.id === $("#template-source").value,
      );
      event.submitter.disabled = true;
      try {
        await request(
          "/templates",
          json({
            workflow_id: source.id,
            revision: source.revision,
            name: $("#template-name").value.trim(),
            id: $("#template-id").value.trim(),
          }),
        );
        panel.close();
        await refresh();
        toast("Template saved in this workspace.");
      } catch (error) {
        event.submitter.disabled = false;
        errorIn(panel, error);
      }
    };
  }
  function render() {
    if (!state.identity) return;
    if ($("#page-workflows")) renderWorkflows();
    renderApprovals();
    if (document.activeElement?.id !== "case-search") renderCases();
    renderDocuments();
    renderApps();
    renderSync();
    renderTemplates();
    routing.paint();
    workspace.paint();
    $("#business-approval-count").textContent =
      state.summary?.pending_approvals || 0;
  }
  function showSignIn(error) {
    for (const page of pages) {
      const container = $("#page-" + page);
      if (!container) continue;
      container.innerHTML = `<section class="panel business-card"><h2>Connect to this workspace</h2><p>${esc(error.message)}</p><form class="business-sign-in">${field("Workspace or reviewer token", '<input type="password" name="token" required autocomplete="off">')}<button class="button button-primary" type="submit">Connect</button></form></section>`;
      container.querySelector("form").onsubmit = (event) => {
        event.preventDefault();
        sessionStorage.setItem(
          "durable-token",
          new FormData(event.target).get("token"),
        );
        void refresh();
      };
    }
  }
  async function refresh() {
    if (refreshing) return;
    refreshing = true;
    try {
      const identity = await request("/me");
      state.identity = identity.identity;
      window.businessRole = state.identity.role;
      if (state.identity.role === "partner") {
        location.href = "/partner";
        return;
      }
      const [
        summary,
        templates,
        cases,
        approvals,
        documents,
        syncs,
        routingConfig,
        workspaceData,
      ] = await Promise.all([
        request("/status"),
        request("/templates"),
        request("/cases"),
        request("/approvals"),
        request("/documents"),
        request("/synchronizations"),
        request(
          "/routing?history=" + (location.hash === "#routing" ? "1" : "0"),
        ),
        request("/workspace"),
      ]);
      Object.assign(state, {
        summary,
        routing: routingConfig,
        workspace: workspaceData,
        catalog: templates.connectors,
        templates: templates.templates,
        example: templates.example || {},
        workflows: summary.workflows,
        apps: summary.connections,
        cases: cases.cases,
        approvals: approvals.approvals,
        documents: documents.documents,
        syncs: syncs.items,
      });
      render();
      if (state.identity.role !== "admin") {
        $("#connection-pill").textContent = "Workspace connected";
        $("#connection-pill").classList.remove("offline");
      }
      if (
        state.modal === "run" &&
        state.selectedRun &&
        $("#business-dialog")?.open
      )
        await paintRun(state.selectedRun);
      if (
        state.modal === "case" &&
        state.selectedCase &&
        $("#business-dialog")?.open
      )
        await paintCase(state.selectedCase);
      if (
        state.modal === "sync" &&
        state.selectedSync &&
        $("#business-dialog")?.open
      )
        await paintSync(state.selectedSync);
    } catch (error) {
      if (!state.identity) showSignIn(error);
      else if (pages.includes(location.hash.slice(1))) toast(error.message);
    } finally {
      refreshing = false;
    }
  }
  const routing = routingPage({
    state,
    request,
    api,
    dialog,
    esc,
    field,
    button,
    input,
    options,
    tools,
    pretty,
    json,
    canEdit,
    badge,
    date,
    errorIn,
    toast,
    refresh,
    openRun,
  });
  const exchange = invoiceExchange({
    request,
    esc,
    button,
    field,
    badge,
    dialog,
    json,
    date,
    errorIn,
    toast,
  });
  const services = partnerServicesView({
    state,
    esc,
    button,
    field,
    badge,
    date,
    dialog,
    request,
    json,
    errorIn,
    refresh,
    toast,
    openDocument,
  });
  const intelligence = intelligenceView({
    services,
    state,
    esc,
    button,
    field,
    badge,
    date,
    dialog,
    request,
    json,
    errorIn,
    refresh,
    toast,
  });
  const payables = payablesView({
    state,
    request,
    json,
    esc,
    button,
    field,
    dialog,
    badge,
    date,
    icon,
    toast,
    refresh,
    errorIn,
    download,
  });
  const workspace = workspaceView({
    state,
    request,
    json,
    esc,
    pretty,
    button,
    field,
    dialog,
    badge,
    date,
    canEdit,
    icon,
    toast,
    refresh,
    errorIn,
    routing,
  });
  const builder = createWorkflowBuilder({
    routing: () => state.routing,
    workflows: () => state.workflows,
    api,
    toast,
    esc,
    icon,
    dialog,
    applications: () => state.apps,
    catalog: () => state.catalog,
    onSaved: () => {
      builder.close();
      state.editing = false;
      void refresh();
    },
  });
  async function editWorkflow(id) {
    const workflow =
      state.workflows.find((w) => w.id === id) ||
      (await request("/workflows/" + id));
    if (!canEdit()) {
      await openRunDefinition(workflow);
      return;
    }
    state.editing = true;
    location.hash = "workflows";
    $("#page-workflows").innerHTML =
      tools(button("Back to workflows", 'data-business="close-builder"')) +
      '<div id="builder-container"></div>';
    builder.open(workflow, $("#builder-container"));
  }
  async function openRunDefinition(workflow) {
    dialog(
      workflow.name,
      `<p>${esc(workflow.description)}</p><div class="run-steps">${workflow.steps.map((s) => `<article><h3>${esc(s.name)}</h3><p>${esc(s.kind)} · ${esc(s.depends_on.join(", ") || "Starts immediately")}</p></article>`).join("")}</div>`,
    );
  }
  function newWorkflow() {
    const panel = dialog(
      "Create workflow",
      `<form id="new-workflow-form">${field("Name", input("new-workflow-name", "My business workflow", "text", 'required maxlength="100"'))}${field("Workflow ID", input("new-workflow-id", "my-workflow", "text", 'required pattern="[a-z][a-z0-9_-]{0,63}"'))}<p>Start with an input reference and a preparation step. Add decisions, approvals and application actions in the builder.</p><button class="button button-primary" type="submit">Open visual builder</button></form>`,
    );
    panel.querySelector("form").onsubmit = (event) => {
      event.preventDefault();
      const name = $("#new-workflow-name").value,
        id = $("#new-workflow-id").value;
      panel.close();
      state.editing = true;
      location.hash = "workflows";
      $("#page-workflows").innerHTML =
        tools(button("Back to workflows", 'data-business="close-builder"')) +
        '<div id="builder-container"></div>';
      builder.open(
        {
          id,
          name,
          category: "general",
          description: "",
          case_key: "{{input.reference}}",
          case_title: "Case {{input.reference}}",
          input_schema: {
            type: "object",
            required: ["reference"],
            properties: { reference: { type: "string" } },
          },
          sample_input: { reference: "REF-1001" },
          steps: [
            {
              id: "prepare",
              name: "Prepare input",
              kind: "set",
              depends_on: [],
              inputs: { reference: "{{input.reference}}" },
              position: { x: 40, y: 80 },
            },
          ],
          enabled: true,
        },
        $("#builder-container"),
      );
    };
  }
  async function installRecipe(id, runAfter = false) {
    const template = state.templates.find((t) => t.id === id);
    if (!template) return;
    const connections = [
      ...new Set(
        (template.definition.steps || [])
          .filter((s) => s.connection)
          .map((s) => s.connection),
      ),
    ];
    const panel = dialog(
      "Set up " + template.name,
      `<form id="install-template-form"><p>${esc(template.description)}</p>${[...state.workflows, ...state.syncs].some((item) => item.id === id) ? "<p>Reinstalling will replace the current configuration with this template. Your previous revisions and run history will be kept.</p>" : ""}${connections
        .map((connection) => {
          const used = (template.definition.steps || [])
            .filter((s) => s.connection === connection)
            .map((s) => s.operation);
          const compatible = state.apps.filter((app) =>
            used.every(
              (operation) =>
                state.catalog[app.profile]?.operations?.[operation] ||
                app.operations?.[operation],
            ),
          );
          return field(
            "Application for " + connection.replace("local-", ""),
            `<select data-connection-override="${esc(connection)}">${options(
              compatible.map((a) => [a.id, a.name]),
              connection,
            )}</select>`,
          );
        })
        .join(
          "",
        )}<p class="footnote">Local examples store their work in this workspace. External connectors use the URLs and secret references you configure.</p><button class="button button-primary" type="submit">Install template</button></form>`,
    );
    panel.querySelector("form").onsubmit = async (event) => {
      event.preventDefault();
      event.submitter.disabled = true;
      try {
        const overrides = Object.fromEntries(
          [...panel.querySelectorAll("[data-connection-override]")].map(
            (select) => [select.dataset.connectionOverride, select.value],
          ),
        );
        const installed = await request(
          "/templates/" + id + "/install",
          json({ connections: overrides }),
        );
        panel.close();
        toast("Template installed.");
        await refresh();
        if (installed.kind === "workflow") {
          if (runAfter) await runWorkflow(installed.definition.id);
          else await editWorkflow(installed.definition.id);
        } else location.hash = "synchronization";
      } catch (error) {
        errorIn(panel, error);
        event.submitter.disabled = false;
      }
    };
  }
  async function recordPicker(workflow, properties) {
    if (
      properties.po_number &&
      properties.partner_id &&
      workflow.steps.some((s) => s.kind === "document")
    ) {
      const { purchase_orders } = await request("/purchase-orders");
      return purchase_orders.map((po) => ({
        label: `${po.id} · ${po.id === state.example.po_number ? state.example.supplier_name + " (example)" : po.partner_id} · ${po.currency} ${po.total}`,
        fields: { po_number: po.id, partner_id: po.partner_id },
      }));
    }
    const stock = workflow.steps.find(
      (s) => s.operation === "stock.check" && s.inputs.sku === "{{input.sku}}",
    );
    if (
      !properties.sku ||
      !stock ||
      !state.apps.some(
        (app) => app.id === stock.connection && app.kind === "local",
      )
    )
      return [];
    const { records } = await request(
      "/applications/" + stock.connection + "/records/inventory",
    );
    return records.map(({ id, data }) => ({
      label: `${id} · ${data.name || "Inventory"} · ${data.quantity ?? 0} in stock${data.example ? " (example)" : ""}`,
      fields: { sku: id },
      price: data.price,
    }));
  }
  function wireRecordPicker(panel, choices) {
    const select = panel.querySelector("#saved-record");
    if (!select) return;
    const control = (key) => panel.querySelector(`[data-run-input="${key}"]`);
    const calculate = () => {
      const record = choices[select.value];
      const quantity = control("quantity")?.valueAsNumber;
      if (
        Number.isFinite(record?.price) &&
        Number.isFinite(quantity) &&
        control("amount")
      )
        control("amount").value = (record.price * quantity).toFixed(2);
    };
    const reference = control("reference");
    let previousReference = reference?.value;
    select.onchange = () => {
      const record = choices[select.value];
      if (!record) return;
      if (
        record.fields.po_number &&
        reference &&
        (!reference.value || reference.value === previousReference)
      ) {
        previousReference = "AP-" + record.fields.po_number;
        reference.value = previousReference;
      }
      for (const [key, value] of Object.entries(record.fields))
        control(key).value = value;
      calculate();
    };
    control("quantity")?.addEventListener("input", calculate);
    for (const key of Object.keys(choices[0].fields))
      control(key).addEventListener("input", () => {
        select.value = "";
      });
  }
  async function runWorkflow(id) {
    const workflow = state.workflows.find((w) => w.id === id);
    if (!workflow) return;
    const properties = workflow.input_schema.properties || {};
    let values = workflow.sample_input || {};
    const choices = await recordPicker(workflow, properties);
    const picker = choices.length
      ? field(
          choices[0].fields.po_number
            ? "Saved purchase order"
            : "Warehouse product",
          `<select id="saved-record"><option value="">Use form values</option>${options(choices.map((item, index) => [index, item.label]))}</select>`,
        )
      : "";
    const note = Object.keys(values).length
      ? `<p class="footnote">Review the prefilled inputs before starting. ${button("Clear inputs", 'type="button" id="clear-inputs"')}</p>`
      : "";
    const key = crypto.randomUUID();
    const panel = dialog(
      "Run " + workflow.name,
      `<form id="start-workflow-form"><p>${esc(workflow.description)}</p>${note}${picker}<div class="business-form-grid">${Object.entries(
        properties,
      )
        .map(([name, schema]) =>
          field(
            schema.title || human(name),
            schema.type === "boolean"
              ? `<select data-run-input="${esc(name)}" data-type="boolean"><option value="false">No</option><option value="true" ${values[name] ? "selected" : ""}>Yes</option></select>`
              : `<input data-run-input="${esc(name)}" data-type="${esc(schema.type || "string")}" type="${["number", "integer"].includes(schema.type) ? "number" : "text"}" step="${schema.type === "integer" ? "1" : "any"}" value="${esc(values[name] ?? "")}" ${(workflow.input_schema.required || []).includes(name) ? "required" : ""}>`,
          ),
        )
        .join(
          "",
        )}</div><button class="button button-primary" type="submit">Start workflow</button></form>`,
    );
    wireRecordPicker(panel, choices);
    panel.querySelector("#clear-inputs")?.addEventListener("click", () => {
      values = {};
      panel.querySelectorAll("[data-run-input]").forEach((el) => {
        el.value = el.dataset.type === "boolean" ? "false" : "";
      });
      if (choices.length) $("#saved-record").value = "";
    });
    panel.querySelector("form").onsubmit = async (event) => {
      event.preventDefault();
      event.submitter.disabled = true;
      try {
        const data = Object.fromEntries(
          [...panel.querySelectorAll("[data-run-input]")].map((input) => [
            input.dataset.runInput,
            input.dataset.type === "string" ? input.value : parse(input.value),
          ]),
        );
        const result = await request(
          "/runs",
          json({
            workflow_id: id,
            input: { ...values, ...data },
            request_key: key,
          }),
        );
        panel.close();
        toast("Workflow started.");
        await refresh();
        await openRun(result.id);
      } catch (error) {
        errorIn(panel, error);
        event.submitter.disabled = false;
      }
    };
  }
  function facts(data) {
    return `<dl class="case-facts">${Object.entries(data || {})
      .map(
        ([key, value]) =>
          `<div><dt>${esc(human(key))}</dt><dd>${typeof value === "object" ? `<pre>${esc(pretty(value))}</pre>` : esc(value)}</dd></div>`,
      )
      .join("")}</dl>`;
  }
  function preserveDetails(target, html) {
    const opened = [...target.querySelectorAll("details")].map(
      (detail, index) => (detail.open ? index : -1),
    );
    target.innerHTML = html;
    target
      .querySelectorAll("details")
      .forEach((detail, index) => (detail.open = opened.includes(index)));
  }
  async function paintRun(id) {
    const run = await request("/runs/" + id);
    const target = $("#run-detail-content");
    if (!target) return;
    const previousScroll =
      target.querySelector(".flow-scroll")?.scrollLeft || 0;
    preserveDetails(
      target,
      `${workspace.graph(run)}<div class="detail-summary">${badge(run.state)}${button("Open business case", `data-case="${esc(run.case_id)}"`)}</div><div class="run-steps">${run.steps.map((step) => `<article><div class="run-step-heading"><div>${icon(step.kind === "approval" ? "check-circle" : step.kind === "document" ? "file" : "bolt")}<h3>${esc(step.name)}</h3></div>${badge(step.state)}</div><p>${esc(step.kind === "action" ? (state.apps.find((a) => a.id === step.node.connection)?.name || step.node.connection) + " · " + human(step.node.operation) : step.kind === "approval" ? "A person reviews this proposal before dependent steps continue." : step.kind === "document" ? "Waiting for a partner document and its review." : step.kind === "condition" ? "Selects a business branch using the current input." : human(step.kind))}</p>${routing.deliveries(step.deliveries)}${step.due && step.state.startsWith("waiting_") ? `<p>Due ${esc(date(step.due))}</p>` : ""}${canEdit() && step.state === "waiting_callback" ? button("Submit callback", `data-callback-run="${esc(id)}" data-callback-step="${esc(step.id)}"`) : ""}${step.error ? `<p class="form-error">${esc(step.error)}</p>` : ""}${step.output ? `<details><summary>Step result</summary><pre>${esc(pretty(step.output))}</pre></details>` : ""}${step.state === "waiting_approval" ? `<button class="text-button" data-run-approval="${esc(id)}">Open approval inbox</button>` : ""}${canEdit() && ["failed", "uncertain"].includes(step.state) ? button("Review retry", `data-step-retry="${esc(step.id)}" data-step-run="${esc(id)}" data-step-state="${esc(step.state)}"`) : ""}</article>`).join("")}</div><details><summary>Workflow input</summary>${facts(run.current_input)}</details>`,
    );
    if (target.querySelector(".flow-scroll"))
      target.querySelector(".flow-scroll").scrollLeft = previousScroll;
  }
  async function openRun(id) {
    const panel = dialog(
      "Workflow run",
      '<div id="run-detail-content"></div>',
      true,
    );
    state.modal = "run";
    state.selectedRun = id;
    await paintRun(id);
  }
  async function openApproval(id) {
    const approval = state.approvals.find((a) => a.id === id);
    if (!approval) return;
    const valueAt = (path) =>
      path
        .split(".")
        .reduce((value, part) => value?.[part], approval.current_input);
    const panel = dialog(
      "Review business proposal",
      `<form id="approval-review-form"><div class="detail-summary">${badge(approval.state)}<span>${esc(approval.case_title)}</span></div><h3>${esc(approval.title)}</h3><p>Review the proposal and update only the permitted fields. Your decision and corrections are recorded on the case.</p><div class="business-form-grid">${approval.fields
        .map((f) =>
          field(
            f.label || human(f.path),
            f.type === "boolean"
              ? `<select data-approval-field="${esc(f.path)}" data-type="boolean">${options(
                  [
                    ["false", "No"],
                    ["true", "Yes"],
                  ],
                  String(valueAt(f.path) || false),
                )}</select>`
              : `<input data-approval-field="${esc(f.path)}" data-type="${esc(f.type)}" type="${["integer", "number"].includes(f.type) ? "number" : "text"}" step="any" value="${esc(valueAt(f.path) ?? "")}" ${f.required ? "required" : ""}>`,
          ),
        )
        .join(
          "",
        )}</div><details><summary>Original proposal</summary><pre>${esc(pretty(approval.current_input))}</pre></details>${field("Review note", '<textarea id="approval-note" rows="3" required placeholder="What did you verify or change?"></textarea>')}<div class="dialog-choice-actions"><button class="button button-secondary" type="button" id="reject-proposal">Reject proposal</button><button class="button button-primary" type="submit">Approve and continue</button></div></form>`,
    );
    async function decide(decision) {
      try {
        if (!$("#approval-note").value.trim())
          throw new Error("Add a review note.");
        const changes =
          decision === "approve"
            ? Object.fromEntries(
                [...panel.querySelectorAll("[data-approval-field]")].map(
                  (input) => [
                    input.dataset.approvalField,
                    input.dataset.type === "string"
                      ? input.value
                      : parse(input.value),
                  ],
                ),
              )
            : {};
        await request(
          "/approvals/" + id + "/decide",
          json({
            decision,
            changes,
            note: $("#approval-note").value,
            version: approval.version,
          }),
        );
        panel.close();
        toast(
          decision === "approve"
            ? "Proposal approved. The workflow can continue."
            : "Proposal rejected.",
        );
        await refresh();
      } catch (error) {
        errorIn(panel, error);
      }
    }
    panel.querySelector("form").onsubmit = (event) => {
      event.preventDefault();
      void decide("approve");
    };
    $("#reject-proposal").onclick = () => void decide("reject");
  }
  async function paintCase(id) {
    const data = await request("/cases/" + id),
      target = $("#case-detail-content");
    if (!target) return;
    preserveDetails(
      target,
      `<div class="detail-summary">${badge(data.state)}<strong>${esc(data.external_key)}</strong><span>${esc(data.partner_id || "Internal case")}</span></div><h3>${esc(data.title)}</h3><details><summary>Original business context</summary>${facts(data.data)}</details>${(data.source_events || []).map((source) => `<section class="case-source"><h3>${esc(human(source.event.type))}</h3><p>${esc(source.event.source)} · ${esc(source.event.id)}</p>${facts(source.event.data)}</section>`).join("")}<div class="case-related"><h3>Workflow runs</h3>${data.runs.map((run) => button(`${esc(run.workflow)} · ${esc(human(run.state))}`, `data-run-detail="${esc(run.id)}"`)).join("")}<h3>Documents and partner requests</h3>${data.documents.map((d) => button(`${esc(d.filename)} · ${esc(human(d.state))}`, `data-document="${esc(d.id)}"`)).join("") || "<p>No documents received yet.</p>"}${data.requests
        .filter((r) => r.state === "open")
        .map(
          (r) =>
            `<p class="pending-request">${icon("file")}${esc(r.title)} · ${esc(r.partner_id)}${button("Upload", `data-upload-case="${esc(id)}" data-upload-request="${esc(r.id)}"`)}</p>`,
        )
        .join(
          "",
        )}</div><h3>Linked deliveries</h3>${routing.deliveries(data.deliveries) || "<p>No deliveries yet.</p>"}<details><summary>Related events and routes</summary><pre>${esc(pretty(data.events))}</pre></details><h3>Case timeline</h3><div class="case-timeline">${data.timeline.map((event) => `<article><div class="timeline-marker"></div><section><strong>${esc(human(event.kind))}</strong><time>${esc(date(event.created))} · ${esc(event.actor)}</time><p>${esc(event.body.note || event.body.text || event.body.title || event.body.name || event.body.filename || event.body.error || "")}</p>${event.body.output ? `<details><summary>Application result</summary><pre>${esc(pretty(event.body.output))}</pre></details>` : ""}${event.body.changes ? `<details><summary>Reviewed corrections</summary><pre>${esc(pretty(event.body.changes))}</pre></details>` : ""}</section></article>`).join("")}</div>`,
    );
  }
  async function openCase(id) {
    const panel = dialog(
      "Business case",
      `<div id="case-detail-content"></div><form id="case-note-form">${field("Add context to the case", '<textarea id="case-note" rows="3" required maxlength="4000" placeholder="Partner response, investigation note or handover…"></textarea>')}<button class="button button-primary" type="submit">Add note</button></form>`,
      true,
    );
    state.modal = "case";
    state.selectedCase = id;
    await paintCase(id);
    panel.querySelector("#case-note-form").onsubmit = async (event) => {
      event.preventDefault();
      try {
        await request(
          "/cases/" + id + "/notes",
          json({ text: $("#case-note").value }),
        );
        $("#case-note").value = "";
        await paintCase(id);
      } catch (error) {
        errorIn(panel, error);
      }
    };
  }
  function operationRow(name = "", operation = {}) {
    return `<div class="operation-row"><input class="operation-name" aria-label="Operation name" value="${esc(name)}" placeholder="Action name, e.g. stock.reserve" required><select class="operation-method" aria-label="HTTP method">${options(
      ["GET", "POST", "PUT", "PATCH", "DELETE"].map((v) => [v, v]),
      operation.method || "POST",
    )}</select><input class="operation-path" aria-label="Operation path" value="${esc(operation.path || "/events")}" placeholder="/api/orders/{order_id}" required><select class="operation-safety" aria-label="Receiver idempotency">${options(
      [
        ["none", "No deduplication contract"],
        ["key", "Receiver deduplicates Idempotency-Key"],
      ],
      operation.idempotency || "none",
    )}</select><button type="button" class="text-button" data-remove-operation>Remove</button></div>`;
  }
  function applicationForm(id = null) {
    const existing = state.apps.find((a) => a.id === id) || {
      id: "my-application",
      name: "My application",
      kind: "local",
      profile: "generic",
      base_url: "",
      token_env: "",
      settings: {},
    };
    const panel = dialog(
      id ? "Configure application" : "Connect an application",
      `<form id="application-form"><div class="business-form-grid">${field("Application name", input("application-name", existing.name, "text", 'required maxlength="100"'))}${field("Connection ID", input("application-id", existing.id, "text", 'required pattern="[a-z][a-z0-9_-]{0,63}"'))}${field(
        "Connector",
        `<select id="application-profile">${options(
          Object.entries(state.catalog).map(([key, v]) => [key, v.name]),
          existing.profile,
        )}</select>`,
      )}${field(
        "Connection type",
        `<select id="application-kind">${options(
          [
            ["local", "Local application"],
            ["http", "External HTTP service"],
          ],
          existing.kind,
        )}</select>`,
      )}</div><div id="http-connection-fields">${field("Base URL", input("application-url", existing.base_url || "http://127.0.0.1:8090", "url"))}${field("Bearer token environment name", input("application-token", existing.token_env, "text", 'placeholder="MY_SERVICE_TOKEN"'))}${field("HMAC secret environment name", input("application-signing", existing.signing_secret_env || "", "text", 'placeholder="MY_SERVICE_SIGNING_SECRET"'))}<div id="github-settings" class="business-form-grid">${field("Repository owner", input("application-owner", existing.settings.owner || ""))}${field("Repository name", input("application-repo", existing.settings.repo || ""))}</div><h3>HTTP action paths</h3><p class="footnote">Override profile actions or add a named action. Path parameters come from action inputs. Select deduplication only when the receiver implements it.</p><div id="connection-operations">${Object.entries(
        existing.operations || {},
      )
        .map(([name, op]) => operationRow(name, op))
        .join(
          "",
        )}</div><button class="text-button" type="button" id="add-connection-operation">Add HTTP action</button><p class="footnote">Secrets stay in the worker environment. Local examples store records in this workspace. HTTP profiles call the service you configure when a workflow runs.</p></div><label class="checkbox-label"><input id="application-enabled" type="checkbox" ${existing.enabled !== false ? "checked" : ""}>Enabled</label><button class="button button-primary" type="submit">Save connection</button></form>`,
    );
    $("#add-connection-operation").onclick = () =>
      $("#connection-operations").insertAdjacentHTML(
        "beforeend",
        operationRow(),
      );
    panel.addEventListener("click", (event) => {
      if (event.target.matches("[data-remove-operation]"))
        event.target.closest(".operation-row").remove();
    });
    const toggle = () => {
      $("#http-connection-fields").hidden =
        $("#application-kind").value !== "http";
      $("#github-settings").hidden =
        $("#application-profile").value !== "github";
    };
    toggle();
    $("#application-kind").onchange = toggle;
    $("#application-profile").onchange = () => {
      if (["github", "webhook"].includes($("#application-profile").value))
        $("#application-kind").value = "http";
      if ($("#application-profile").value === "github")
        $("#application-url").value = "https://api.github.com";
      toggle();
    };
    panel.querySelector("form").onsubmit = async (event) => {
      event.preventDefault();
      try {
        const operations = {};
        for (const row of panel.querySelectorAll(".operation-row")) {
          const name = row.querySelector(".operation-name").value.trim();
          if (!name || operations[name])
            throw new Error("Use unique action names.");
          operations[name] = {
            method: row.querySelector(".operation-method").value,
            path: row.querySelector(".operation-path").value,
            idempotency: row.querySelector(".operation-safety").value,
          };
        }
        const { revision, ...original } = existing;
        const body = {
          ...original,
          id: $("#application-id").value,
          name: $("#application-name").value,
          profile: $("#application-profile").value,
          operations: $("#application-kind").value === "http" ? operations : {},
          kind: $("#application-kind").value,
          base_url:
            $("#application-kind").value === "http"
              ? $("#application-url").value
              : "",
          token_env: $("#application-token").value.trim(),
          signing_secret_env: $("#application-signing").value.trim(),
          settings: {
            ...existing.settings,
            owner: $("#application-owner").value,
            repo: $("#application-repo").value,
          },
          enabled: $("#application-enabled").checked,
        };
        await request("/applications/" + body.id, json(body, "PUT"));
        panel.close();
        toast("Application connection saved.");
        await refresh();
      } catch (error) {
        errorIn(panel, error);
      }
    };
  }
  const defaultCollections = {
    warehouse: ["inventory", "reservations"],
    storefront: ["products", "orders"],
    ticketing: ["tickets"],
    logistics: ["shipments", "instructions", "pallets"],
    notifications: ["notifications"],
    accounts: ["invoices"],
    generic: ["records"],
  };
  async function openRecords(id, collection = null) {
    const connection = state.apps.find((a) => a.id === id),
      collections = defaultCollections[connection.profile] || ["records"];
    collection = collection || collections[0];
    const data = await request(
      "/applications/" + id + "/records/" + encodeURIComponent(collection),
    );
    const panel = dialog(
      connection.name,
      `<div class="business-toolbar"><label class="field-label">Collection<select id="record-collection">${options(
        collections.map((c) => [c, human(c)]),
        collection,
      )}</select></label>${canEdit() ? button("New record", 'id="new-application-record"', "primary") : ""}</div><div class="table-scroll"><table><thead><tr><th>Record</th><th>Values</th><th>Version</th><th></th></tr></thead><tbody>${data.records
        .map(
          (row, i) =>
            `<tr><td><strong>${esc(row.id)}</strong></td><td><div class="record-values">${Object.entries(
              row.data,
            )
              .filter(([, v]) => typeof v !== "object")
              .slice(0, 8)
              .map(
                ([key, value]) =>
                  `<span>${esc(human(key))}<strong>${esc(value)}</strong></span>`,
              )
              .join(
                "",
              )}</div></td><td>${row.version}</td><td>${canEdit() ? button("Edit", `data-edit-record="${i}"`) : ""}</td></tr>`,
        )
        .join("")}</tbody></table></div>`,
      true,
    );
    $("#record-collection").onchange = (event) =>
      void openRecords(id, event.target.value);
    panel
      .querySelectorAll("[data-edit-record]")
      .forEach(
        (button) =>
          (button.onclick = () =>
            editRecord(
              id,
              collection,
              data.records[Number(button.dataset.editRecord)],
            )),
      );
    $("#new-application-record")?.addEventListener("click", () =>
      editRecord(id, collection, null),
    );
  }
  function editRecord(connection, collection, record) {
    const defaults =
      collection === "inventory"
        ? { sku: "", name: "", quantity: 0, price: 0 }
        : collection === "products"
          ? { sku: "", name: "", stock: 0, price: 0 }
          : { reference: "", status: "new" };
    const data = record?.data || defaults;
    const useSku = ["inventory", "products"].includes(collection) && !record;
    const panel = dialog(
      record ? "Edit application record" : "Create application record",
      `<form id="record-edit-form">${field(useSku ? "Product SKU" : "Record ID", input("record-id", record?.id || "", "text", `required ${record ? "readonly" : ""}`))}<div id="record-value-fields">${Object.entries(
        data,
      )
        .filter(
          ([key, v]) =>
            typeof v !== "object" &&
            !(useSku && key === "sku") &&
            key !== "example",
        )
        .map(([key, value]) =>
          field(
            human(key),
            `<input data-record-field="${esc(key)}" data-type="${typeof value}" ${typeof value === "number" ? `type="number" min="0" step="${key === "price" ? "0.01" : "1"}"` : ""} value="${esc(value)}" required>`,
          ),
        )
        .join(
          "",
        )}</div><button class="button button-primary" type="submit">Save record</button></form>`,
    );
    panel.querySelector("form").onsubmit = async (event) => {
      event.preventDefault();
      try {
        const values = { ...data };
        if (useSku) values.sku = $("#record-id").value;
        for (const element of panel.querySelectorAll("[data-record-field]"))
          values[element.dataset.recordField] =
            element.dataset.type === "string"
              ? element.value
              : parse(element.value);
        await request(
          "/applications/" +
            connection +
            "/records/" +
            encodeURIComponent(collection) +
            "/" +
            encodeURIComponent($("#record-id").value),
          json({ data: values, expected_version: record?.version || 0 }, "PUT"),
        );
        panel.close();
        await openRecords(connection, collection);
      } catch (error) {
        errorIn(panel, error);
      }
    };
  }
  function invoiceItemRow(item = {}) {
    return `<div class="invoice-item-row"><input class="invoice-sku" aria-label="Invoice SKU" placeholder="SKU" value="${esc(item.sku || "")}" required><input class="invoice-quantity" aria-label="Invoice quantity" type="number" min="1" step="1" value="${esc(item.quantity || 1)}" required><input class="invoice-price" aria-label="Invoice unit price" type="number" min="0" step=".01" value="${esc(item.unit_price ?? "")}" placeholder="Unit price" required><button class="text-button" type="button" data-remove-invoice-item>Remove</button></div>`;
  }
  function invoiceFields(data = {}) {
    return `<div class="business-form-grid">${["invoice_number", "po_number", "supplier_id", "currency", "date", "total", "supplier_gstin"].map((name) => field(name === "supplier_gstin" ? "Supplier GSTIN" : human(name), `<input data-invoice-field="${name}" value="${esc(data[name] ?? (name === "currency" ? "INR" : ""))}" ${name === "date" || name === "supplier_gstin" ? "" : "required"} ${name === "total" ? 'type="number" step=".01" min=".01"' : ""}>`)).join("")}</div><h3>Invoice line items</h3><div class="invoice-items">${(Array.isArray(data.items) && data.items.length ? data.items : [{}]).map((item) => invoiceItemRow(item || {})).join("")}</div><button class="text-button" type="button" id="add-invoice-item">Add line item</button>`;
  }
  function readInvoice(panel) {
    const data = Object.fromEntries(
      [...panel.querySelectorAll("[data-invoice-field]")].map((el) => [
        el.dataset.invoiceField,
        el.value,
      ]),
    );
    if (!data.supplier_gstin) delete data.supplier_gstin;
    data.items = [...panel.querySelectorAll(".invoice-item-row")].map(
      (row) => ({
        sku: row.querySelector(".invoice-sku").value,
        quantity: Number(row.querySelector(".invoice-quantity").value),
        unit_price: row.querySelector(".invoice-price").value,
      }),
    );
    return data;
  }
  function wireInvoice(panel, changed = () => {}) {
    $("#add-invoice-item").onclick = () => {
      panel
        .querySelector(".invoice-items")
        .insertAdjacentHTML("beforeend", invoiceItemRow());
      changed();
    };
    panel.addEventListener("click", (event) => {
      if (event.target.matches("[data-remove-invoice-item]")) {
        event.target.closest(".invoice-item-row").remove();
        changed();
      }
    });
    panel.addEventListener("input", (e) => {
      if (e.target.matches("[data-invoice-field],.invoice-item-row input"))
        changed();
    });
  }
  async function openDocument(id) {
    const doc = await request("/documents/" + id),
      editable =
        doc.state === "needs_review" && state.identity.role !== "viewer";
    const invoice =
      !doc.validation.profile || doc.validation.profile === "invoice";
    const readFields = () =>
      invoice ? readInvoice(panel) : workspace.readReport(panel, doc);
    const panel = dialog(
      invoice ? "Invoice review" : "Document review",
      `<div class="detail-summary">${badge(doc.state)}<strong>${esc(doc.filename)}</strong><span>${esc(doc.partner_id)}</span>${doc.actor?.startsWith("email:") ? badge("email") : ""}${payables.versionsButton(doc.id)}${canEdit() && invoice && doc.state === "approved" ? button("Export invoice", `data-exchange="${esc(doc.id)}"`) : ""}</div><div id="ap-match-panel"></div><div class="document-review-grid"><section><h3>Extracted ${esc(doc.validation.profile || "invoice")} fields</h3><p>Compare the extracted values with the original file. Correct them before approving the document.</p><form id="document-review-form">${invoice ? invoiceFields(doc.extracted) : workspace.report(doc)}<div id="invoice-validation" class="invoice-validation"></div>${editable ? field("Review note", '<textarea id="document-review-note" required rows="3" placeholder="What did you verify or correct?"></textarea>') : ""}<div class="dialog-choice-actions">${button("Download original", `type="button" id="download-original-document"`)}${editable ? `${button(invoice ? "Check three-way match" : "Check document", 'type="button" id="check-invoice"')}${button("Reject document", 'type="button" id="reject-document"')}${button("Approve and release", 'type="submit" id="approve-document"', "primary")}` : ""}</div></form></section><section class="document-source"><h3>Original extracted text</h3><p>${esc(doc.validation.method || "document extraction")} · the original file is retained for review.</p><pre>${esc(doc.raw_text || "No text was extracted. Download the original and enter verified fields manually.")}</pre></section></div>`,
      true,
    );
    const showValidation = (validation) => {
      const target = panel.querySelector("#invoice-validation");
      panel.querySelector("#ap-match-panel").innerHTML =
        intelligence.review(validation) + payables.match(validation);
      target.innerHTML = `${workspace.checks(validation)}${badge(validation.valid ? "matched" : "needs_review")}<ul>${validation.errors.map((error) => `<li>${esc(error)}</li>`).join("")}</ul>`;
      intelligence.gate(panel, validation);
    };
    showValidation(doc.validation);
    let revision = 0;
    function edited() {
      ++revision;
      if (!editable) return;
      panel.querySelector("#approve-document").disabled = true;
      panel.querySelector("#invoice-validation").textContent =
        "Check the updated fields before approving.";
      panel.querySelector("#ap-match-panel").replaceChildren();
    }
    if (!invoice) $("#profile-fields").oninput = edited;
    else wireInvoice(panel, edited);
    $("#download-original-document").onclick = () =>
      download("/documents/" + id + "/download", doc.filename).catch((error) =>
        errorIn(panel, error),
      );
    if (!editable) {
      panel
        .querySelectorAll("input,select,textarea")
        .forEach((el) => (el.disabled = true));
      if (invoice) $("#add-invoice-item").hidden = true;
      return;
    }
    $("#check-invoice").onclick = async () => {
      try {
        const current = ++revision;
        const result = await request(
          "/documents/" + id + "/validate",
          json({ fields: readFields() }),
        );
        if (current === revision && panel.isConnected) showValidation(result);
      } catch (error) {
        errorIn(panel, error);
      }
    };
    async function review(decision) {
      try {
        const note = $("#document-review-note").value;
        if (!note.trim()) throw new Error("Add a review note.");
        await request(
          "/documents/" + id + "/review",
          json({
            fields: readFields(),
            decision,
            note,
            risk_acknowledged:
              panel.querySelector("#risk-ack")?.checked === true,
            version: doc.version,
          }),
        );
        panel.close();
        toast(
          decision === "approve"
            ? "Document approved."
            : "Document rejected. The partner can submit a replacement.",
        );
        await refresh();
      } catch (error) {
        errorIn(panel, error);
      }
    }
    panel.querySelector("form").onsubmit = (event) => {
      event.preventDefault();
      void review("approve");
    };
    $("#reject-document").onclick = () => void review("reject");
  }
  async function uploadDocument(caseId = "", requestId = "") {
    const candidates = state.cases.filter((c) => c.partner_id);
    if (!candidates.length) {
      toast("Start a workflow with a partner document request first.");
      return;
    }
    const panel = dialog(
      "Upload a partner document",
      `<form id="upload-document-form">${field(
        "Business case",
        `<select id="document-case">${options(
          candidates.map((c) => [c.id, c.title + " · " + c.partner_id]),
          caseId || candidates[0].id,
        )}</select>`,
      )}<div id="document-request-field"></div>${field("Document file", '<input id="document-file" type="file" required accept=".pdf,.txt,.csv,.json,.png,.jpg,.jpeg,.edi,.edifact">')}<p>Upload EDIFACT INVOIC, JSON, CSV, labeled text or a PDF. Scanned documents use OCR when the optional local tools are installed.</p><p class="footnote">Up to 10 MiB per file. A reviewer checks the file before the workflow continues.</p><button class="button button-primary" type="submit" id="document-upload-submit">Upload and extract</button></form>`,
    );
    async function updateRequest() {
      const c = await request("/cases/" + $("#document-case").value);
      $("#document-request-field").innerHTML = field(
        "Open request",
        `<select id="document-request">${options([["", "Attach invoice to case only"], ...c.requests.filter((r) => r.state === "open").map((r) => [r.id, r.title + " · " + r.po_number])], requestId || c.requests.find((r) => r.state === "open")?.id)}</select>`,
      );
    }
    await updateRequest();
    $("#document-case").onchange = () => void updateRequest();
    panel.querySelector("form").onsubmit = async (event) => {
      event.preventDefault();
      const submit = $("#document-upload-submit");
      submit.disabled = true;
      submit.textContent = "Uploading and extracting…";
      try {
        const file = $("#document-file").files[0];
        if (!file || file.size > 10 * 1024 * 1024)
          throw new Error("Choose a file up to 10 MiB.");
        const selected = state.cases.find(
          (c) => c.id === $("#document-case").value,
        );
        const data = new FormData();
        data.append("case_id", selected.id);
        data.append("partner_id", selected.partner_id);
        data.append("request_id", $("#document-request").value);
        data.append("file", file);
        const result = await request("/documents/upload", {
          method: "POST",
          body: data,
        });
        panel.close();
        await refresh();
        await openDocument(result.id);
      } catch (error) {
        errorIn(panel, error);
        submit.disabled = false;
        submit.textContent = "Upload and extract";
      }
    };
  }
  async function purchaseOrders() {
    const data = await request("/purchase-orders");
    const panel = dialog(
      "Purchase orders",
      `${canEdit() ? button("Create purchase order", 'id="new-po"', "primary") : ""}<div class="table-scroll"><table><thead><tr><th>Reference</th><th>Supplier</th><th>Amount</th><th>Items</th><th>Receiving</th></tr></thead><tbody>${data.purchase_orders.map((po) => `<tr><td>${esc(po.id)}</td><td>${esc(po.partner_id)}${po.id === state.example.po_number ? " · " + esc(state.example.supplier_name) + " (example)" : ""}</td><td>${esc(po.currency)} ${esc(po.total)}</td><td>${po.items.length}</td><td>${payables.tools("Goods receipts", po.id)}</td></tr>`).join("")}</tbody></table></div>`,
    );
    $("#new-po")?.addEventListener("click", () => {
      const form = dialog(
        "Create purchase order",
        `<form id="create-po-form"><div class="business-form-grid">${field("Purchase order number", input("po-id", "", "text", "required"))}${field("Partner ID", input("po-partner", "", "text", "required"))}${field("Currency", input("po-currency", "INR", "text", 'required pattern="[A-Z]{3}"'))}</div><h3>Line items</h3><div class="invoice-items">${invoiceItemRow()}</div><button class="text-button" type="button" id="add-invoice-item">Add line item</button><button class="button button-primary" type="submit">Save purchase order</button></form>`,
      );
      wireInvoice(form);
      form.querySelector("form").onsubmit = async (event) => {
        event.preventDefault();
        try {
          const items = readInvoice(form).items,
            total = items
              .reduce(
                (sum, item) => sum + item.quantity * Number(item.unit_price),
                0,
              )
              .toFixed(2);
          await request(
            "/purchase-orders",
            json({
              id: $("#po-id").value,
              partner_id: $("#po-partner").value,
              currency: $("#po-currency").value,
              items,
              total,
            }),
          );
          form.close();
          toast("Purchase order saved.");
          await purchaseOrders();
        } catch (error) {
          errorIn(form, error);
        }
      };
    });
  }
  function syncFieldRow(rule = {}) {
    return `<div class="sync-field-row"><input class="sync-left-path" aria-label="Left application field" placeholder="Left field" value="${esc(rule.left || "")}" required><input class="sync-right-path" aria-label="Right application field" placeholder="Right field" value="${esc(rule.right || "")}" required><select class="sync-owner" aria-label="Field owner">${options(
      [
        ["left", "Left application owns"],
        ["right", "Right application owns"],
        ["manual", "Human review"],
      ],
      rule.owner || "left",
    )}</select><button type="button" class="text-button" data-remove-sync-field>Remove</button></div>`;
  }
  function configureSync(id = null) {
    const existing = state.syncs.find((s) => s.id === id) || {
      id: "my-sync",
      name: "My application synchronization",
      left_connection: "local-warehouse",
      right_connection: "local-storefront",
      left_collection: "inventory",
      right_collection: "products",
      left_key: "sku",
      right_key: "sku",
      fields: [{ left: "quantity", right: "stock", owner: "left" }],
      interval_seconds: 0,
      enabled: true,
    };
    const apps = state.apps.filter(
      (a) =>
        state.catalog[a.profile]?.operations?.["records.put"] &&
        state.catalog[a.profile]?.operations?.["records.list"],
    );
    const panel = dialog(
      "Configure two-way synchronization",
      `<form id="sync-form"><div class="business-form-grid">${field("Name", input("sync-name", existing.name, "text", "required"))}${field("Sync ID", input("sync-id", existing.id, "text", 'required pattern="[a-z][a-z0-9_-]{0,63}"'))}${field(
        "Left application",
        `<select id="sync-left">${options(
          apps.map((a) => [a.id, a.name]),
          existing.left_connection,
        )}</select>`,
      )}${field(
        "Right application",
        `<select id="sync-right">${options(
          apps.map((a) => [a.id, a.name]),
          existing.right_connection,
        )}</select>`,
      )}${field("Left collection", input("sync-left-collection", existing.left_collection, "text", "required"))}${field("Right collection", input("sync-right-collection", existing.right_collection, "text", "required"))}${field("Left identity field", input("sync-left-key", existing.left_key, "text", "required"))}${field("Right identity field", input("sync-right-key", existing.right_key, "text", "required"))}</div><h3>Who owns each field?</h3><p>Owned fields follow their source application. Human-review fields become visible differences for a person to resolve.</p><div id="sync-fields">${existing.fields.map(syncFieldRow).join("")}</div><button class="text-button" type="button" id="add-sync-field">Add field rule</button>${field("Automatic interval in seconds (0 for manual)", input("sync-interval", existing.interval_seconds, "number", 'min="0" max="86400"'))}<label class="checkbox-label"><input id="sync-enabled" type="checkbox" ${existing.enabled ? "checked" : ""}>Enabled</label><button class="button button-primary" type="submit">Save synchronization</button></form>`,
      true,
    );
    $("#add-sync-field").onclick = () =>
      $("#sync-fields").insertAdjacentHTML("beforeend", syncFieldRow());
    panel.onclick = (event) => {
      if (event.target.matches("[data-remove-sync-field]"))
        event.target.closest(".sync-field-row").remove();
    };
    panel.querySelector("form").onsubmit = async (event) => {
      event.preventDefault();
      try {
        const fields = [...panel.querySelectorAll(".sync-field-row")].map(
          (row) => ({
            left: row.querySelector(".sync-left-path").value,
            right: row.querySelector(".sync-right-path").value,
            owner: row.querySelector(".sync-owner").value,
          }),
        );
        const body = {
          id: $("#sync-id").value,
          name: $("#sync-name").value,
          left_connection: $("#sync-left").value,
          right_connection: $("#sync-right").value,
          left_collection: $("#sync-left-collection").value,
          right_collection: $("#sync-right-collection").value,
          left_key: $("#sync-left-key").value,
          right_key: $("#sync-right-key").value,
          fields,
          interval_seconds: Number($("#sync-interval").value),
          enabled: $("#sync-enabled").checked,
        };
        await request("/synchronizations/" + body.id, json(body, "PUT"));
        panel.close();
        toast("Synchronization configuration saved.");
        await refresh();
      } catch (error) {
        errorIn(panel, error);
      }
    };
  }
  async function previewSync(id) {
    const accepted = await request(
      "/synchronizations/" + id + "/run",
      json({ dry_run: true }),
    );
    dialog(
      "Synchronization preview",
      '<div id="sync-detail-content"><p>Comparing application records…</p></div>',
      true,
    );
    state.modal = "sync";
    state.selectedSync = accepted.id;
    await paintSync(accepted.id);
  }
  async function paintSync(id) {
    const run = await request("/sync-runs/" + id),
      target = $("#sync-detail-content");
    if (!target) return;
    target.innerHTML = `<div class="detail-summary">${badge(run.state)}<span>${run.plan.length} proposed record updates · ${run.conflicts.length} review differences</span>${run.state === "preview" ? button("Apply these changes", `data-apply-sync="${esc(id)}"`, "primary") : ""}</div>${run.error ? `<p class="form-error">${esc(run.error)}</p>` : ""}<div class="table-scroll"><table><thead><tr><th>Record</th><th>Target</th><th>Field changes</th><th>Applied</th></tr></thead><tbody>${run.plan.map((item) => `<tr><td>${esc(item.key)}</td><td>${esc(item.side)}</td><td>${item.changes.map((change) => `<div class="sync-change"><strong>${esc(change.field)}</strong><span>${esc(String(change.before ?? "missing"))}</span><span>becomes ${esc(String(change.after))}</span></div>`).join("")}</td><td>${item.applied ? "Yes" : "No"}</td></tr>`).join("")}</tbody></table></div>${run.conflicts.length ? `<h3>Human-review differences</h3><div class="sync-conflicts">${run.conflicts.map((conflict) => `<article><h4>${esc(conflict.body.key)} · ${esc(conflict.body.field.left)} / ${esc(conflict.body.field.right)}</h4><div class="sync-pair"><span>Left<strong>${esc(String(conflict.body.left))}</strong></span><span>Right<strong>${esc(String(conflict.body.right))}</strong></span></div>${badge(conflict.state)}${conflict.state === "pending" && run.state === "conflicts" ? `<div class="card-actions">${button("Use left value", `data-resolve-sync="${esc(conflict.id)}" data-source-side="left"`)}${button("Use right value", `data-resolve-sync="${esc(conflict.id)}" data-source-side="right"`)}</div>` : ""}</article>`).join("")}</div>` : ""}<p class="footnote">Preview does not change application records. Application record versions are checked again when changes are applied.</p>`;
  }
  function retryStep(runId, step, stateValue) {
    const panel = dialog(
      "Review workflow retry",
      `<form id="retry-business-step">${field("Reason", '<textarea id="retry-step-reason" rows="3" required></textarea>')}${stateValue === "uncertain" ? '<label class="checkbox-label"><input id="retry-step-force" type="checkbox" required>I checked the receiver and accept duplicate risk.</label>' : ""}<button class="button button-primary" type="submit">Queue original action again</button></form>`,
    );
    panel.querySelector("form").onsubmit = async (event) => {
      event.preventDefault();
      try {
        await request(
          "/runs/" + runId + "/steps/" + step + "/retry",
          json({
            reason: $("#retry-step-reason").value,
            force: $("#retry-step-force")?.checked || false,
          }),
        );
        panel.close();
        await openRun(runId);
      } catch (error) {
        errorIn(panel, error);
      }
    };
  }
  document.addEventListener("click", async (event) => {
    const element = event.target.closest("button,a");
    if (!element) return;
    if (element.matches(".nav-link[data-page=workflows]") && state.editing) {
      state.editing = false;
      builder.close();
      await refresh();
    }
    try {
      if (element.dataset.exchange)
        return await exchange.open(element.dataset.exchange);
      if (element.dataset.services) return await services.open();
      if (element.dataset.issuers) return await intelligence.issuers();
      if (element.hasAttribute("data-receive"))
        return await payables.receive(element.dataset.receive);
      if (element.dataset.versions)
        return await payables.history(element.dataset.versions);
      if (element.dataset.workspace) return await workspace.click(element);
      if (
        element.dataset.routeCommand ||
        element.dataset.inspectDelivery ||
        element.dataset.callbackStep
      )
        return await routing.click(element);
      const action = element.dataset.business;
      if (action === "refresh") await refresh();
      if (action === "publish-template") publishTemplate();
      if (action === "templates") location.hash = "templates";
      if (action === "new-workflow") newWorkflow();
      if (action === "close-builder") {
        state.editing = false;
        builder.close();
        await refresh();
      }
      if (action === "new-application") applicationForm();
      if (action === "new-sync") configureSync();
      if (action === "upload") await uploadDocument();
      if (action === "sample-invoice")
        await download("/samples/invoice.pdf", "sample-invoice.pdf");
      if (action === "purchase-orders") await purchaseOrders();
      if (element.dataset.editWorkflow)
        await editWorkflow(element.dataset.editWorkflow);
      if (element.dataset.runWorkflow)
        await runWorkflow(element.dataset.runWorkflow);
      if (element.dataset.installTemplate)
        await installRecipe(element.dataset.installTemplate);
      if (element.dataset.templateRun)
        await installRecipe(element.dataset.templateRun, true);
      if (element.dataset.runDetail) await openRun(element.dataset.runDetail);
      if (element.dataset.case) await openCase(element.dataset.case);
      if (element.dataset.approval)
        await openApproval(element.dataset.approval);
      if (element.dataset.runApproval) {
        $("#business-dialog")?.close();
        location.hash = "approvals";
      }
      if (element.dataset.appEdit) applicationForm(element.dataset.appEdit);
      if (element.dataset.appRecords)
        await openRecords(element.dataset.appRecords);
      if (element.dataset.document)
        await openDocument(element.dataset.document);
      if (element.dataset.uploadCase)
        await uploadDocument(
          element.dataset.uploadCase,
          element.dataset.uploadRequest || "",
        );
      if (element.dataset.syncEdit) configureSync(element.dataset.syncEdit);
      if (element.dataset.syncPreview)
        await previewSync(element.dataset.syncPreview);
      if (element.dataset.syncDetail) {
        dialog(
          "Synchronization run",
          '<div id="sync-detail-content"></div>',
          true,
        );
        state.modal = "sync";
        state.selectedSync = element.dataset.syncDetail;
        await paintSync(element.dataset.syncDetail);
      }
      if (element.dataset.applySync) {
        await request(
          "/sync-runs/" + element.dataset.applySync + "/apply",
          json({}),
        );
        await paintSync(element.dataset.applySync);
      }
      if (element.dataset.resolveSync) {
        const conflict = element.dataset.resolveSync,
          side = element.dataset.sourceSide,
          runId = state.selectedSync;
        const panel = dialog(
          "Review synchronization value",
          `<form id="sync-resolution-form"><p>Use the ${esc(side)} application's value for this difference.</p>${field("Decision note", '<textarea id="sync-resolution-note" rows="3" required></textarea>')}<button class="button button-primary" type="submit">Record decision and update</button></form>`,
        );
        panel.querySelector("form").onsubmit = async (e) => {
          e.preventDefault();
          try {
            await request(
              "/sync-conflicts/" + conflict + "/resolve",
              json({ side, note: $("#sync-resolution-note").value }),
            );
            panel.close();
            dialog(
              "Synchronization result",
              '<div id="sync-detail-content"></div>',
              true,
            );
            state.modal = "sync";
            state.selectedSync = runId;
            await paintSync(runId);
          } catch (error) {
            errorIn(panel, error);
          }
        };
      }
      if (element.dataset.stepRetry)
        retryStep(
          element.dataset.stepRun,
          element.dataset.stepRetry,
          element.dataset.stepState,
        );
    } catch (error) {
      toast(error.message);
    }
  });
  window.addEventListener("hashchange", () => {
    if (location.hash !== "#workflows" && state.editing) {
      state.editing = false;
      builder.close();
    }
    if (pages.includes(location.hash.slice(1)) || !location.hash) {
      workspace.paint();
      void refresh();
    }
  });
  setInterval(() => {
    if (
      !document.hidden &&
      (pages.includes(location.hash.slice(1)) || location.hash === "")
    )
      void refresh();
  }, 2000);
  void refresh();
}
