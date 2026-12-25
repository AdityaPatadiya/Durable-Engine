// Shared views use the same run, document and receipt dialogs as their source pages.
export function workspaceView({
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
}) {
  const $ = (s) => document.querySelector(s);
  const titles = {
    shipment: "Shipment inspection",
    security: "Security investigation",
  };
  const types = {
    workflow: "Workflow",
    file: "File batch",
    sync: "Sync",
    delivery: "Delivery",
  };
  const glyph = {
    workflow: "branch",
    file: "file",
    sync: "activity",
    delivery: "queue",
    approval: "check-circle",
    document: "file",
    trigger: "play",
    condition: "branch",
    fanout: "layers",
    publish: "globe",
  };
  const title = (x) =>
    String(x || "")
      .replaceAll("_", " ")
      .replaceAll("-", " ");
  const link = (page, label) =>
    `<a class="ws-link" href="#${page}">${label} ${icon("arrow-right")}</a>`;
  const action = (key, id) => `data-workspace="${key}" data-key="${esc(id)}"`;
  const opt = (id, text, selected) =>
    `<option value="${esc(id)}" ${selected === id ? "selected" : ""}>${esc(text)}</option>`;
  const empty = (note) => `<p class="ws-empty">${note}</p>`;
  const facts = (label, value) =>
    `<details><summary>${label}</summary><pre>${esc(pretty(value))}</pre></details>`;
  let selected = "",
    kind = "",
    offset = 0,
    search = {},
    pages = [0],
    filter = "",
    profile = "",
    generation = 0;
  const count = (value) => Number(value || 0).toLocaleString();
  function rows(items) {
    return (
      items
        .map((r) => {
          const attr = {
            workflow: "run-detail",
            file: "run",
            sync: "sync-detail",
            delivery: "inspect-delivery",
          }[r.kind];
          const name =
            (
              { workflow: state.workflows, sync: state.syncs }[r.kind] || []
            ).find((x) => x.id === r.name)?.name || r.name;
          const clickable = canEdit() || !["file", "delivery"].includes(r.kind);
          return `<button class="ws-row" ${clickable ? "data-" + attr + '="' + esc(r.id) + '"' : "disabled"}><span class="ws-icon">${icon(glyph[r.kind])}</span><span><strong>${esc(name)}</strong><small>${types[r.kind]} · ${esc(date(r.at))} · ${esc(r.id.slice(0, 8))}</small></span>${badge(r.state)}${clickable ? icon("arrow-right") : ""}</button>`;
        })
        .join("") || empty("Your runs will appear here as work starts.")
    );
  }
  function home() {
    const w = state.workspace,
      s = state.summary,
      d = w.delivery_counts;
    const metrics = [
      ["Workflow runs", s.runs, "branch", "workflows"],
      ["Events", w.event_count, "activity", "explorer"],
      ["Delivered", d.succeeded, "check-circle", "ledger"],
      ["Business cases", s.cases, "layers", "cases"],
    ];
    const queue = [
      ["Manager approvals", s.pending_approvals, "approvals"],
      ["Documents to review", s.documents_for_review, "documents"],
      ["Sync conflicts", s.sync_conflicts, "synchronization"],
      [
        "Failed or uncertain deliveries",
        (d.failed || 0) + (d.uncertain || 0),
        "ledger",
      ],
    ];
    const max = Math.max(1, ...w.hourly.map(([a, b]) => a + b));
    const bars = w.hourly
      .map(
        ([a, b], i) =>
          `<span title="${24 - i}–${23 - i} hours ago · ${a} delivered · ${b} need attention"><i style="height:${(b / max) * 100}%"></i><b style="height:${(a / max) * 100}%"></b></span>`,
      )
      .join("");
    const totals = w.hourly.reduce(([a, b], [c, d]) => [a + c, b + d], [0, 0]);
    return `<div class="ws-stack">
 <section class="ws-hero"><div><div class="ws-kicker">${icon("flask")} GUIDED EXAMPLES</div><h2>Follow an alert to a decision</h2><p>Watch the engine verify a report, simulate approval and deliver the result. Examples run in a temporary workspace.</p>
 <div class="ws-actions">${
   canEdit()
     ? Object.entries(titles)
         .map(([id, label]) => button(icon("play") + label, action("tour", id)))
         .join("")
     : link("map", "Explore integrations")
 }</div></div>
 <div class="ws-art" aria-hidden="true"><svg viewBox="0 0 330 144"><path d="M38 72H84C119 72 99 34 140 34H175C227 34 206 72 253 72H293 M84 72C119 72 99 110 140 110H175C227 110 206 72 253 72"/><circle r="4" cx="84" cy="72"/><circle r="4" cx="253" cy="72"/></svg>${["activity", "file", "check-circle", "database"].map((x) => `<span>${icon(x)}</span>`).join("")}</div></section>
 <div class="ws-metrics">${metrics.map(([name, value, i, page]) => `<a class="panel" href="#${page}"><span class="ws-icon">${icon(i)}</span><span>${name}<strong>${count(value)}</strong></span></a>`).join("")}</div>
 <div class="ws-columns"><section class="panel ws-card"><header><h2>Recent activity</h2>${link("activity", "View all")}</header>${rows(w.activity)}<footer>${link("workflows", "Open workflows")}${link("map", "Integration map")}</footer></section>
 <div class="ws-stack"><section class="panel ws-card"><header><h2>Needs attention</h2>${icon("inbox")}</header>${queue.map(([name, value, page]) => `<a class="ws-queue" href="#${page}">${name}<strong class="${value ? "ws-warn" : ""}">${count(value)}</strong></a>`).join("")}</section>
 <section class="panel ws-card"><header><h2>Delivery activity</h2><small>Last 24 hours</small></header><div class="ws-bars">${bars}</div><div class="ws-legend"><span>${count(totals[0])} delivered</span><span>${count(totals[1])} need attention</span></div></section></div></div></div>`;
  }
  // Lay out each dependency column once, using the same coordinates for nodes and paths.
  function draw(nodes) {
    const byId = new Map(nodes.map((n) => [n.id, n]));
    const levels = [];
    function depth(n) {
      if (n.level != null) return n.level;
      n.level = 0;
      n.level = Math.max(
        0,
        ...n.parents
          .filter((id) => byId.has(id))
          .map((id) => depth(byId.get(id)) + 1),
      );
      (levels[n.level] ??= []).push(n);
      return n.level;
    }
    nodes.forEach(depth);
    const height =
      Math.max(1, ...levels.map((group) => group.length)) * 120 + 12;
    levels.forEach((group, i) =>
      group.forEach((n, j) => {
        n.x = 16 + i * 230;
        n.y = height / 2 + (j - (group.length - 1) / 2) * 120;
      }),
    );
    const lines = nodes
      .map((n) =>
        n.parents
          .map((id) => {
            const p = byId.get(id);
            if (!p) return "";
            const mid = (p.x + 184 + n.x) / 2;
            return `<path class="${n.live ? "ws-live" : ""}" d="M${p.x + 184} ${p.y} C${mid} ${p.y} ${mid} ${n.y} ${n.x} ${n.y}" /> <circle cx="${n.x}" cy="${n.y}" r="3"/>`;
          })
          .join(""),
      )
      .join("");
    return `<div class="flow-scroll" tabindex="0" aria-label="Connected steps"><div class="ws-flow" style="height:${height}px;width:${levels.length * 230 - 14}px"><svg aria-hidden="true">${lines}</svg>${nodes
      .map((n) => {
        const tag = n.attr ? "button" : "div";
        return `<${tag} ${n.attr || ""} class="ws-node ${n.live ? "ws-active" : ""}" style="left:${n.x}px;top:${n.y - 50}px" title="${esc(n.name)}"><small>${icon(glyph[n.kind] || "bolt")} ${esc(title(n.kind))}</small><strong>${esc(n.name)}</strong>${n.status ? badge(n.status) : `<small>${esc(n.note)}</small>`}</${tag}>`;
      })
      .join("")}</div></div>`;
  }
  function graph(run, demo = false) {
    return draw(
      run.steps.map((s, i) => ({
        id: s.id,
        parents: s.node.depends_on || [],
        kind: s.kind,
        name: s.name,
        status: s.state,
        live: /^(waiting|running|retry|sending)/.test(s.state),
        attr: action(demo ? "example-step" : "step", i),
      })),
    );
  }
  async function tour(key) {
    const panel = dialog(
      titles[key],
      '<div id="ws-tour" aria-live="polite">Starting a temporary workspace…</div>',
      true,
    );
    try {
      let item = await request("/tour", json({ kind: key }));
      const target = panel.querySelector("#ws-tour");
      let previousStep;
      while (panel.open && panel.isConnected) {
        const expanded = Array.from(
          target.querySelectorAll("details"),
          (d) => d.open,
        );
        const scroll = target.querySelector(".flow-scroll")?.scrollLeft || 0;
        const result = item.case?.deliveries || [];
        const done = item.state !== "running";
        target.innerHTML = `<div class="ws-stack"><div class="detail-summary">${badge(item.state)}<strong>${esc(item.error || item.phase)}</strong></div>${item.run ? graph(item.run, true) : ""}
 <p>Example data only. The engine checks a sample report, simulates human decisions and writes to local destinations.</p>
 ${item.document ? `<div class="ws-evidence">${checks(item.document.validation)}${facts("Report fields", item.document.extracted)}</div>` : ""}
 ${result.map((d) => `<div class="detail-summary">${icon("database")} ${esc(d.destination)} ${badge(d.state)} <small>${d.attempts} delivery attempts</small></div>`).join("")}
 <div class="ws-results">${(item.run?.steps || []).map((s) => facts(esc(s.name), s.output || s.error || s.state)).join("")}</div>
 ${done ? button("Run again", action("tour", key)) : ""}</div>`;
        target
          .querySelectorAll("details")
          .forEach((el, i) => (el.open = !!expanded[i]));
        if (item.run) {
          const track = target.querySelector(".flow-scroll");
          const focus = done
            ? track.querySelector(".ws-node:last-child")
            : track.querySelector(".ws-active");
          track.scrollLeft =
            focus && previousStep !== focus.dataset.key
              ? focus.offsetLeft - (track.clientWidth - focus.offsetWidth) / 2
              : scroll;
          if (focus) previousStep = focus.dataset.key;
        }
        if (done) break;
        await new Promise((resolve) => setTimeout(resolve, 450));
        if (!panel.open || !panel.isConnected) break;
        item = await request("/tour");
      }
    } catch (error) {
      targetError(panel, error);
    }
  }
  function targetError(panel, error) {
    panel.querySelector("#ws-tour").textContent = error.message;
  }
  function integrationMap() {
    const all = {
      workflow: state.workflows,
      pipeline: state.workspace.pipelines,
      sync: state.syncs,
    };
    const paths = Object.entries(all).flatMap(([type, list]) =>
      list.map((item) => ({ item, type, key: type + "/" + item.id })),
    );
    const choice = paths.find((p) => p.key === selected) || paths[0];
    const appName = (id) => state.apps.find((a) => a.id === id)?.name || id;
    let map = "";
    if (choice) {
      const { item, type, key } = choice;
      const feeds = state.routing.subscriptions.filter(
        (x) => x.kind === type && x.target === item.id,
      );
      if (type === "workflow" && item.trigger) {
        feeds.push({
          source: item.trigger.pipeline,
          pattern: item.trigger.event_types.join(", "),
          enabled: true,
        });
      }
      const nodes = feeds.map((s, i) => ({
        id: "feed:" + i,
        name: s.source,
        kind: "trigger",
        note: s.enabled ? s.pattern : "Disabled · " + s.pattern,
        parents: [],
        attr:
          canEdit() && s.id
            ? `data-route-command="subscription" data-id="${esc(s.id)}"`
            : "",
      }));
      nodes.push({
        id: "root:",
        parents: nodes.map((n) => n.id),
        name: item.name,
        kind: type,
        status: item.enabled ? "enabled" : "disabled",
      });
      if (type === "workflow") {
        for (const step of item.steps) {
          const target = step.connection
            ? appName(step.connection)
            : step.pipeline ||
              step.workflow ||
              step.event_type ||
              (step.kind === "document" ? step.profile : "") ||
              step.operation;
          nodes.push({
            id: step.id,
            parents: step.depends_on.length ? step.depends_on : ["root:"],
            name: step.name,
            kind: step.kind,
            note: target || title(step.kind),
            attr: action("node", step.id),
          });
        }
      } else if (type === "pipeline")
        item.destinations.forEach((d, i) =>
          nodes.push({
            id: "to:" + i,
            name: d.name,
            note: d.format,
            kind: d.kind,
            parents: ["root:"],
          }),
        );
      else
        ["left", "right"].forEach((side) =>
          nodes.push({
            id: side,
            name: appName(item[side + "_connection"]),
            note: item[side + "_collection"],
            kind: "sync",
            parents: ["root:"],
          }),
        );
      const outgoing = state.routing.subscriptions.filter(
        (s) => s.source === item.id && type === "pipeline",
      );
      if (type === "pipeline")
        for (const w of state.workflows) {
          if (w.trigger?.pipeline === item.id)
            outgoing.push({
              target: w.id,
              kind: "workflow",
              enabled: w.enabled,
              pattern: w.trigger.event_types.join(", "),
            });
        }
      outgoing.forEach((s, i) =>
        nodes.push({
          id: "sub:" + i,
          name: s.target,
          kind: s.kind,
          note: s.enabled ? s.pattern : "Disabled · " + s.pattern,
          parents: ["root:"],
          attr: action("path", s.kind + "/" + s.target),
        }),
      );
      map = `<section class="panel ws-card"><header><h2>Connected systems</h2><select id="ws-path" aria-label="Integration path">${paths.map((p) => opt(p.key, title(p.type) + " · " + p.item.name, key)).join("")}</select></header>
 ${draw(nodes)}<footer>${link(type === "workflow" ? "workflows" : type === "pipeline" ? "connections" : "synchronization", "Open " + type + " settings")}${link("routing", "Event routing")}</footer></section>`;
    }
    return `<div class="ws-stack">${map}<div class="ws-pair">${state.summary.attachments
      .map((p) => {
        const id = p.id + "-review",
          installed = state.routing.subscriptions.find((s) => s.id === id);
        return `<section class="panel ws-card"><header><h2>${esc(p.name)}</h2>${badge(!p.configured ? "setup_required" : installed?.enabled ? "enabled" : installed ? "disabled" : "ready")}</header><p>${p.id === "intellifim" ? "Open an investigation, request findings and return the approved verdict to IntelliFIM." : "Request a pallet inspection and apply a manager’s hold or release decision in ProvenanceGuard."}</p>
 <footer>${button("Connection setup", action("setup", p.id))}${installed ? button("Show workflow", action("path", "workflow/" + id)) : ""}</footer></section>`;
      })
      .join("")}</div>
 <section class="panel ws-card"><header><h2>Application connections</h2>${link("applications", "Manage")}</header><div class="ws-actions">${state.apps.map((a) => button(icon("globe") + esc(a.name), action("app", a.id))).join("")}</div></section></div>`;
  }
  function setup(id) {
    const project = state.summary.attachments.find((p) => p.id === id);
    const prefix = id.toUpperCase() + "_REVIEW_",
      source = id + "-review";
    const old = state.routing.subscriptions.find((s) => s.id === source);
    const panel = dialog(
      project.name + " connection",
      `<p>Set the engine’s base URL and service token in the server environment. Use the same token on the receiving application. Restart both services after changing configuration.</p><pre>${prefix}URL\n${prefix}TOKEN</pre>
 <p>After setup, send ${id === "intellifim" ? "normalized events" : "alerts"} to <strong>${source}</strong>. The reviewing partner will receive document requests.</p>
 ${canEdit() && project.configured ? `<form>${field("Reviewing partner ID", `<input name="partner" required maxlength="100" value="${esc(old?.inputs?.partner_id || "")}">`)}<p>${old ? "This replaces the current review workflow, subscription and HTTP connection." : "Setup creates the input pipeline, review workflow, subscription and HTTP connection."}</p><button type="submit" class="button button-primary">${old ? "Update connection" : "Connect application"}</button></form>` : empty("An administrator must configure the service before connecting.")}`,
    );
    const form = panel.querySelector("form");
    if (form)
      form.onsubmit = async (e) => {
        e.preventDefault();
        try {
          await request(
            "/attachments/" + id,
            json({ partner_id: form.elements.partner.value }),
          );
          panel.close();
          selected = "workflow/" + source;
          await refresh();
          toast(
            "Review workflow saved. Configure the producer to send events to " +
              source +
              ".",
          );
        } catch (error) {
          errorIn(panel, error);
        }
      };
  }
  function explorer() {
    return `<div class="ws-stack"><form class="panel ws-card ws-filters" id="ws-search">${field("Search events", `<input name="q" placeholder="Type, payload, case or run ID" maxlength="200" value="${esc(search.q)}">`)}${field("Source", `<select name="source">${opt("", "All sources", search.source)}${["internal", ...state.routing.pipelines].map((id) => opt(id, id, search.source)).join("")}</select>`)}${field("Route status", `<select name="state">${["", "pending", "failed", "dispatched", "blocked"].map((id) => opt(id, id || "Any status", search.state)).join("")}</select>`)}<button class="button button-primary" type="submit">${icon("search")}Search</button></form><section class="panel ws-card" id="ws-events"></section></div>`;
  }
  function activity() {
    return `<section class="panel ws-card"><header><h2>Execution history</h2><select aria-label="Activity type" id="ws-kind">${opt("", "All types", kind)}${Object.entries(
      types,
    )
      .map(([k, label]) => opt(k, label, kind))
      .join("")}</select></header><div id="ws-history"></div></section>`;
  }
  async function list(isEvent) {
    const target = $(isEvent ? "#ws-events" : "#ws-history");
    if (!target) return;
    const token = ++generation;
    const url = isEvent
      ? "/explorer?" + new URLSearchParams({ ...search, before: pages.at(-1) })
      : "/activity?" + new URLSearchParams({ kind, offset });
    try {
      const { items, next, more } = await request(url);
      if (token !== generation || !target.isConnected) return;
      const body = isEvent
        ? items
            .map(
              (r) =>
                `<button class="ws-row" ${action("trace", r.id)}><span class="ws-icon">${icon("branch")}</span><span><strong>${esc(r.type)}</strong><small>${esc(r.source)} · ${esc(date(r.created))} · ${esc(r.id)}</small></span><span>${r.states ? [...new Set(r.states.split(","))].map(badge).join("") : badge("recorded")}</span>${icon("arrow-right")}</button>`,
            )
            .join("") ||
          empty(
            "No events match this search. Publish an event or import a file to begin.",
          )
        : rows(items);
      const page = isEvent ? pages.length : offset / 40 + 1;
      update(
        target,
        body +
          `<footer>${button("Newer", action("back", isEvent ? "events" : "activity") + (page === 1 ? " disabled" : ""))} Page ${page} ${button("Older", action("next", isEvent ? next : "activity") + (!(next || more) ? " disabled" : ""))}</footer>`,
      );
    } catch (e) {
      target.textContent = e.message;
    }
  }
  async function trace(id) {
    const e = await request("/explorer/" + encodeURIComponent(id));
    const traceLink = (id, label) => button(esc(label), action("trace", id));
    dialog(
      "Event trace",
      `<div class="ws-stack"><h3>${esc(e.type)}</h3><small>${esc(e.source)} · ${date(e.created)} · ${esc(id)}</small>
 <div class="ws-actions">${e.parent ? traceLink(e.parent, "Parent event") : ""}${e.case_id ? button("Business case", `data-case="${esc(e.case_id)}"`) : ""}${e.run_id ? button("Workflow run", `data-run-detail="${esc(e.run_id)}"`) : ""}${button("Refresh", action("trace", id))}</div>
 ${e.runs.length ? `<h3>Triggered workflows</h3><div class="ws-actions">${e.runs.map((r) => button(esc(r.workflow) + " · " + esc(title(r.state)), `data-run-detail="${esc(r.id)}"`)).join("")}</div>` : ""}
 ${e.file && canEdit() ? button("Open file batch · row " + e.file.position, `data-run="${esc(e.file.run_id)}" data-close="business-dialog"`) : ""}
 ${facts("Event payload", e.body)}
 <h3>Routes and results</h3>${
   e.routes
     .map(
       (
         r,
       ) => `<div><div class="detail-summary"><strong>${esc(r.config.target)}</strong>${badge(r.state)}
 ${r.config.kind === "workflow" && r.result.id ? button("View run", `data-run-detail="${esc(r.result.id)}"`) : ""}
 ${canEdit() && r.state === "failed" ? button("Retry route", action("retry-route", r.id) + ` data-event="${esc(id)}"`) : ""}</div>${r.error ? `<p class="form-error">${esc(r.error)}</p>` : ""}${facts("Route details", { configuration: r.config, result: r.result })}</div>`,
     )
     .join("") || empty("No matching subscriptions.")
 }
 ${e.deliveries.length ? `<h3>Delivery receipts</h3>${routing.deliveries(e.deliveries)}` : ""}
 ${e.children.length ? `<h3>Child events</h3><div class="ws-actions">${e.children.map((c) => traceLink(c.id, c.type)).join("")}</div>` : ""}
 </div>`,
      true,
    );
  }
  // Customer home: invoice outcomes in business language. Engine details live on #engine.
  function invoiceHome() {
    const s = state.summary || {},
      w = state.workspace,
      d = w.delivery_counts || {};
    const invoices = state.documents.filter(
      (x) =>
        (x.validation.profile || "invoice") === "invoice" &&
        x.state !== "superseded",
    );
    const open = invoices.filter((x) => x.state === "needs_review");
    const checks = [
      ["Possible duplicate invoices", (x) => x.validation.duplicates?.length],
      [
        "Goods not fully received",
        (x) =>
          x.validation.three_way && x.validation.three_way.status !== "received",
      ],
      ["High payment risk", (x) => x.validation.risk?.level === "high"],
      ["GST registration problem", (x) => x.validation.gst?.state === "blocked"],
    ].map(([name, test]) => [name, open.filter(test)]);
    const flagged = new Set(checks.flatMap(([, items]) => items));
    const rupees = [...flagged]
      .filter((x) => (x.extracted.currency || "INR") === "INR")
      .reduce((sum, x) => sum + (Number(x.extracted.total) || 0), 0);
    const money = new Intl.NumberFormat("en-IN", {
      style: "currency",
      currency: "INR",
      maximumFractionDigits: 0,
    }).format(rupees);
    const metrics = [
      ["Invoices to review", open.length, "file", "documents"],
      ["Waiting for approval", s.pending_approvals, "check-circle", "approvals"],
      [
        "Approved invoices",
        invoices.filter((x) => x.state === "approved").length,
        "layers",
        "documents",
      ],
      ["Awaiting supplier upload", w.open_requests.length, "inbox", "documents"],
    ];
    const problems = (d.failed || 0) + (d.uncertain || 0);
    const recent = invoices
      .slice(0, 6)
      .map(
        (x) =>
          `<button class="ws-row" data-document="${esc(x.id)}"><span class="ws-icon">${icon("file")}</span><span><strong>${esc(x.extracted.invoice_number || x.filename)}</strong><small>${esc(x.partner_id)} · ${esc(x.validation.reference || x.extracted.po_number || "No purchase order yet")} · ${esc(date(x.created))}</small></span>${badge(x.state)}${icon("arrow-right")}</button>`,
      )
      .join("");
    const start = [
      state.identity?.role !== "viewer"
        ? button(icon("upload") + "Upload an invoice", 'data-business="upload"', "primary")
        : "",
      state.example.po_number
        ? button(icon("download") + "Download sample invoice", 'data-business="sample-invoice"')
        : "",
      link("documents", "Open invoices"),
    ].join("");
    return `<div class="ws-stack">
 <section class="ws-hero"><div><div class="ws-kicker">${icon("check-circle")} BEFORE YOU PAY</div><h2>Every supplier invoice, checked</h2><p>Parakh compares each invoice with its purchase order and the goods you received, flags duplicates, payment-detail changes and GST problems, then sends it for approval.</p>
 <div class="ws-actions">${start}</div></div>
 <div class="ws-art" aria-hidden="true"><svg viewBox="0 0 330 144"><path d="M38 72H84C119 72 99 34 140 34H175C227 34 206 72 253 72H293 M84 72C119 72 99 110 140 110H175C227 110 206 72 253 72"/><circle r="4" cx="84" cy="72"/><circle r="4" cx="253" cy="72"/></svg>${["file", "layers", "check-circle", "lock"].map((x) => `<span>${icon(x)}</span>`).join("")}</div></section>
 <div class="ws-metrics">${metrics.map(([name, value, i, page]) => `<a class="panel" href="#${page}"><span class="ws-icon">${icon(i)}</span><span>${name}<strong>${count(value)}</strong></span></a>`).join("")}</div>
 <div class="ws-columns"><section class="panel ws-card"><header><h2>Recent invoices</h2>${link("documents", "View all")}</header>${recent || empty("No invoices yet. Upload one, or ask suppliers to send invoices through the supplier portal or by email.")}</section>
 <div class="ws-stack"><section class="panel ws-card"><header><h2>Caught before payment</h2>${icon("alert")}</header><p class="parakh-amount"><strong>${money}</strong>in invoices flagged for review</p>${checks.map(([name, items]) => `<a class="ws-queue" href="#documents">${name}<strong class="${items.length ? "ws-warn" : ""}">${count(items.length)}</strong></a>`).join("")}</section>
 <section class="panel ws-card"><header><h2>Needs attention</h2>${icon("inbox")}</header>
 <a class="ws-queue" href="#approvals">Approvals waiting for you<strong class="${s.pending_approvals ? "ws-warn" : ""}">${count(s.pending_approvals)}</strong></a>
 <a class="ws-queue" href="#documents">Invoices to review<strong class="${open.length ? "ws-warn" : ""}">${count(open.length)}</strong></a>
 ${problems ? `<a class="ws-queue" href="#ledger">Postings to check before retrying<strong class="ws-warn">${count(problems)}</strong></a>` : ""}</section></div></div></div>`;
  }
  function documents() {
    const open = state.workspace.open_requests;
    return `<div class="ws-stack ws-docs"><section class="panel ws-card"><header><h2>Awaiting supplier upload · ${open.length}</h2><a class="ws-link" href="/partner" target="_blank" rel="noopener">Supplier portal ${icon("arrow-up-right")}</a></header>
 ${open.map((r) => `<div class="ws-row"><span class="ws-icon">${icon("file")}</span><span><strong>${esc(r.title)}</strong><small>${esc(r.partner_id)} · ${esc(title(r.profile))} · ${esc(r.reference)}</small></span>${button("Case", `data-case="${esc(r.case_id)}"`)}${state.identity.role !== "viewer" ? button("Upload", `data-upload-case="${esc(r.case_id)}" data-upload-request="${esc(r.id)}"`) : ""}</div>`).join("") || empty("All requests have been answered. New requests appear when a workflow reaches a document step.")}</section>
 <section class="panel ws-card"><header><h2>Verification profiles</h2>${link("routing", "Manage rules")}</header><div class="ws-actions">${state.routing.profiles.map((p) => button(esc(p.name), action("profile", p.id))).join("")}</div></section>
 <div class="ws-actions"><h2>Received documents</h2><select id="ws-profile" aria-label="Document profile">${opt("", "All profiles", profile)}${state.routing.profiles.map((p) => opt(p.id, p.name, profile)).join("")}</select><select id="ws-filter" aria-label="Document status">${["", "needs_review", "approved", "rejected", "superseded", "mismatch", "possible_duplicate", "waiting_for_goods", "high_risk", "AI_assisted", "signature_blocked", "verified_PDF", "email", "GST_verified", "GST_blocked"].map((v) => opt(v, title(v) || "All statuses", filter)).join("")}</select></div></div>`;
  }
  function filterDocs() {
    document.querySelectorAll("#page-documents tbody tr").forEach((row, i) => {
      const doc = state.documents[i];
      const matches = {
        mismatch: !doc.validation.valid,
        email: doc.actor?.startsWith("email:"),
        GST_verified: doc.validation.gst?.state === "verified",
        GST_blocked:
          !!doc.validation.gst &&
          !["verified", "format_only"].includes(doc.validation.gst.state),
        high_risk: doc.validation.risk?.level === "high",
        AI_assisted: Boolean(doc.validation.ai?.suggestions?.length),
        signature_blocked: Boolean(doc.validation.authenticity?.blocked),
        verified_PDF: doc.validation.authenticity?.state === "verified",
        possible_duplicate: Boolean(doc.validation.duplicates?.length),
        waiting_for_goods:
          doc.state === "needs_review" &&
          Boolean(
            doc.validation.three_way &&
            doc.validation.three_way.status !== "received",
          ),
      };
      row.hidden = Boolean(
        (profile && (doc.validation.profile || "invoice") !== profile) ||
        (filter && !(matches[filter] ?? filter === doc.state)),
      );
    });
  }
  function report(doc) {
    const schema = doc.profile?.field_schema || {};
    const entries = Object.entries(schema.properties || {});
    const simple =
      entries.length &&
      entries.every(
        ([, v]) =>
          (v.type === "string" || Array.isArray(v.enum)) &&
          !v.enum?.some((x) => typeof x !== "string"),
      ) &&
      Object.keys(doc.extracted).every(
        (k) =>
          typeof doc.extracted[k] === "string" &&
          Object.hasOwn(schema.properties, k),
      );
    const fields = simple
      ? entries
          .map(([k, v]) => {
            const val = doc.extracted[k] || "";
            const attrs = `data-report="${esc(k)}"`;
            const options = v.enum
              ? ["", ...new Set([...v.enum, ...(val ? [val] : [])])]
              : [];
            return field(
              esc(title(k)),
              v.enum
                ? `<select ${attrs}>${options.map((x) => opt(x, x || "Choose a value", val)).join("")}</select>`
                : `<textarea rows="2" ${attrs}>${esc(val)}</textarea>`,
            );
          })
          .join("")
      : field(
          "Report fields (JSON)",
          `<textarea id="ws-json" rows="10">${esc(pretty(doc.extracted))}</textarea>`,
        );
    return `<div class="ws-stack" id="profile-fields"><strong>Expected reference · ${esc(doc.expected || "Any")}</strong>${fields}</div>`;
  }
  function readReport(panel, doc) {
    const raw = panel.querySelector("#ws-json");
    if (raw) return JSON.parse(raw.value);
    const result = { ...doc.extracted };
    for (const el of panel.querySelectorAll("[data-report]")) {
      const k = el.dataset.report;
      if (el.value || Object.hasOwn(result, k))
        Object.defineProperty(result, k, {
          value: el.value,
          enumerable: true,
          configurable: true,
        });
    }
    return result;
  }
  function checks(v) {
    return `<div class="ws-checks"><strong>${icon(v.valid ? "check-circle" : "alert")} ${esc(title(v.profile || "invoice"))} · revision ${esc(v.revision || 1)}</strong><p>Reference · ${esc(v.reference || "Missing")} · ${v.valid ? "All checks passed" : count(v.errors.length) + " issues"}</p></div>`;
  }
  function update(target, html) {
    if (target._last === html) return;
    const scroll = target.querySelector(".flow-scroll")?.scrollLeft || 0;
    target.innerHTML = html;
    target._last = html;
    if (target.querySelector(".flow-scroll"))
      target.querySelector(".flow-scroll").scrollLeft = scroll;
  }
  function paint() {
    if (!state.workspace) return;
    filterDocs();
    const page = location.hash.slice(1) || "home";
    const render = { home: invoiceHome, engine: home, map: integrationMap, explorer, activity }[page];
    if (typeof render !== "function" || !$("#page-" + page)) return;
    update($("#page-" + page), render());
    if (page === "activity" || page === "explorer")
      void list(page === "explorer");
  }
  document.addEventListener("change", (event) => {
    const { id, value } = event.target;
    if (id === "ws-kind") {
      kind = value;
      offset = 0;
      paint();
    }
    if (id === "ws-path") {
      selected = value;
      paint();
    }
    if (id === "ws-filter") {
      filter = value;
      filterDocs();
    }
    if (id === "ws-profile") {
      profile = value;
      filterDocs();
    }
  });
  document.addEventListener("submit", (e) => {
    if (e.target.id !== "ws-search") return;
    e.preventDefault();
    search = Object.fromEntries(new FormData(e.target));
    pages = [0];
    paint();
  });
  async function click(element) {
    const { workspace: command, key } = element.dataset;
    if (command === "batch-events") {
      search = { source: "file-fanout", q: "urn:file-run:" + key };
      pages = [0];
      location.hash = "explorer";
      return;
    }
    if (command === "tour") return tour(key);
    if (command === "setup") return setup(key);
    if (command === "path") {
      selected = key;
      paint();
    }
    if (command === "trace") return trace(key);
    if (command === "retry-route") {
      await request("/routes/" + key + "/retry", json({}));
      return trace(element.dataset.event);
    }
    if (command === "step" || command === "example-step") {
      const index = Number(key);
      const item =
        command === "step"
          ? document.querySelectorAll("#run-detail-content .run-steps article")[
              index
            ]
          : document.querySelectorAll(".ws-results details")[index];
      if (item) {
        const d = item.matches("details")
          ? item
          : item.querySelector("details");
        if (d) d.open = true;
        item.scrollIntoView({ block: "center" });
      }
    }
    if (command === "next" || command === "back") {
      if (key === "activity")
        offset = Math.max(0, offset + (command === "next" ? 40 : -40));
      else if (command === "back") pages.pop();
      else pages.push(Number(key));
      await list(key !== "activity");
    }
    if (command === "node") {
      const node = state.workflows
        .find((w) => w.id === $("#ws-path").value.split("/")[1])
        .steps.find((s) => s.id === key);
      dialog(
        node.name,
        `<p>${esc(title(node.kind))} · ${esc(state.apps.find((a) => a.id === node.connection)?.name || node.pipeline || (node.kind === "document" ? node.profile : ""))} ${esc(node.operation)}</p>${facts("Step configuration", node)}`,
      );
    }
    if (command === "app") {
      const app = state.apps.find((a) => a.id === key);
      const workflows = state.workflows.filter((w) =>
        w.steps.some((s) => s.connection === key),
      );
      dialog(
        app.name,
        `<p>${esc(app.kind)} · ${esc(app.profile)} ${badge(app.enabled ? "enabled" : "disabled")}</p><h3>Workflows using this application</h3>${workflows.map((w) => button(esc(w.name), action("path", "workflow/" + w.id))).join("") || empty("No workflow steps use this application yet.")}`,
      );
    }
    if (command === "path") $("#business-dialog")?.close();
    if (command === "profile") {
      const p = state.routing.profiles.find((x) => x.id === key);
      dialog(
        p.name,
        `<p>Revision ${esc(p.revision)} · Match on ${esc(p.reference_field)}</p><h3>Required fields</h3><p>${esc(p.field_schema.required?.join(", ") || "None")}</p>${facts("Field schema", p.field_schema)}${facts("Additional rules", p.rules)}`,
      );
    }
  }
  return { paint, click, graph, documents, report, readReport, checks };
}
