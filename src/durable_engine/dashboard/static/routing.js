/* Dashboard controls for durable event routes and verification. */
export function routingPage({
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
}) {
  const $ = (q) => document.querySelector(q);
  const select = (id, list, value) =>
    `<select required id="${id}">${options(
      list.map((x) => [x, x]),
      value,
    )}</select>`;
  const area = (id, v) =>
    `<textarea spellcheck="false" id="${id}" rows="5">${esc(pretty(v))}</textarea>`;
  function form(title, fields, label, submit) {
    const panel = dialog(
      title,
      `<form class="routing-form">${fields}${button(label, 'type="submit"', "primary")}</form>`,
    );
    panel.querySelector("form").onsubmit = async (e) => {
      e.preventDefault();
      e.submitter.disabled = true;
      try {
        const message = await submit();
        panel.close();
        toast(message || "Saved.");
        await refresh();
      } catch (err) {
        errorIn(panel, err);
        e.submitter.disabled = false;
      }
    };
    return panel;
  }
  function subscription(sub = {}) {
    const targetList = () =>
      $("#route-kind").value === "pipeline"
        ? state.routing.pipelines
        : state.workflows.map((w) => w.id);
    form(
      "Event subscription",
      field(
        "Subscription ID",
        input(
          "route-id",
          sub.id,
          "text",
          'required pattern="[a-z][a-z0-9_\\-]{0,63}"',
        ),
      ) +
        field(
          "Source",
          select(
            "route-source",
            ["internal", ...state.routing.pipelines],
            sub.source,
          ),
        ) +
        field(
          "Event type or pattern",
          input(
            "route-pattern",
            sub.pattern || "invoice.approved",
            "text",
            "required",
          ),
        ) +
        field(
          "Send to",
          select("route-kind", ["workflow", "pipeline"], sub.kind),
        ) +
        field("Destination", select("route-target", [])) +
        field(
          "Status",
          select(
            "route-enabled",
            ["Enabled", "Paused"],
            sub.enabled === false ? "Paused" : "Enabled",
          ),
        ) +
        `<details><summary>Filter and map fields</summary><p>Use a rule such as {"path":"data.amount","op":"gt","value":50000}. Leave the mapping empty to use the entire data object.</p>${field("Filter rule", area("route-rule", sub.when || null))}${field("Input mapping", area("route-input", sub.inputs || {}))}</details>`,
      "Save subscription",
      async () => {
        await request(
          "/subscriptions/" + encodeURIComponent($("#route-id").value),
          json(
            {
              source: $("#route-source").value,
              pattern: $("#route-pattern").value,
              kind: $("#route-kind").value,
              target: $("#route-target").value,
              enabled: $("#route-enabled").value === "Enabled",
              when: JSON.parse($("#route-rule").value),
              inputs: JSON.parse($("#route-input").value),
            },
            "PUT",
          ),
        );
      },
    );
    const update = () =>
      ($("#route-target").innerHTML = options(
        targetList().map((x) => [x, x]),
        sub.target,
      ));
    $("#route-kind").onchange = update;
    update();
  }
  function profile(item = {}) {
    form(
      "Verification profile",
      field("Profile ID", input("profile-id", item.id, "text", "required")) +
        field("Name", input("profile-name", item.name, "text", "required")) +
        field(
          "Field matching the request reference",
          input(
            "profile-key",
            item.reference_field || "reference",
            "text",
            "required",
          ),
        ) +
        field(
          "JSON Schema",
          area(
            "profile-schema",
            item.field_schema || {
              type: "object",
              required: ["reference"],
              properties: { reference: { type: "string" } },
            },
          ),
        ) +
        field(
          "Rules on fields, e.g. fields.quantity",
          area("profile-rules", item.rules || []),
        ),
      "Save profile",
      async () => {
        await request(
          "/verification-profiles/" +
            encodeURIComponent($("#profile-id").value),
          json(
            {
              name: $("#profile-name").value,
              reference_field: $("#profile-key").value,
              field_schema: JSON.parse($("#profile-schema").value),
              rules: JSON.parse($("#profile-rules").value),
            },
            "PUT",
          ),
        );
      },
    );
  }
  function upload() {
    form(
      "Import records",
      field(
        "Delivery pipeline",
        select("import-pipeline", state.routing.pipelines, "local-demo"),
      ) +
        field(
          "Event type",
          input("import-event", "file.record", "text", "required"),
        ) +
        field(
          "File format",
          select("import-format", ["csv", "jsonl", "fixed_width"]),
        ) +
        field(
          "Column widths for fixed-width files",
          input(
            "import-columns",
            "",
            "text",
            'placeholder="sku:12,quantity:4"',
          ),
        ) +
        field(
          "Text file up to 1 MiB",
          '<input type="file" required id="import-file">',
        ) +
        "<p>Each accepted row is saved immediately. If a row fails, uploading the same file resumes at that row.</p>",
      "Start import",
      async () => {
        const file = $("#import-file").files[0];
        if (file.size > 1048576)
          throw Error("Use the streaming CLI for files over 1 MiB.");
        const r = await request(
          "/imports",
          json({
            pipeline: $("#import-pipeline").value,
            event_type: $("#import-event").value,
            format: $("#import-format").value,
            columns: $("#import-columns").value,
            content: await file.text(),
          }),
        );
        return `${r.accepted} records accepted · ${r.resumed_past} already imported`;
      },
    );
  }
  const deliveries = (rows) =>
    rows?.length
      ? `<div class="linked-deliveries">${rows.map((d) => `<div><strong>${esc(d.destination)}</strong>${badge(d.state)}<span>${d.attempts} attempts</span>${canEdit() ? button("Inspect", `data-inspect-delivery="${esc(d.id)}"`) : ""}</div>`).join("")}</div>`
      : "";
  function paint() {
    const data = state.routing,
      container = $("#page-routing");
    if (!container || !data || location.hash !== "#routing") return;
    const open = new Set(
      [...container.querySelectorAll("details[open]")].map(
        (el) => el.dataset.id,
      ),
    );
    const admin = canEdit();
    container.innerHTML =
      tools(
        admin
          ? button("Install local examples", 'data-route-command="examples"') +
              button("Import file", 'data-route-command="import"') +
              button(
                "New subscription",
                'data-route-command="subscription"',
                "primary",
              )
          : "",
      ) +
      `<div class="routing-sections"><section class="panel"><h2>Event subscriptions</h2><p>Send a matching event to a workflow or delivery pipeline. Changes apply to future events.</p>${data.subscriptions.map((s) => `<div class="route-row"><strong>${esc(s.id)}</strong><span>${esc(s.source)} · ${esc(s.pattern)} → ${esc(s.target)}</span>${badge(s.enabled ? "enabled" : "paused")}${admin ? button("Edit", `data-route-command="subscription" data-id="${esc(s.id)}"`) : ""}</div>`).join("") || '<p class="footnote">No subscriptions yet. Workflow triggers also appear in the workflow builder.</p>'}</section>
      <section class="panel"><div class="card-heading"><h2>Verification profiles</h2>${admin ? button("New profile", 'data-route-command="profile"') : ""}</div>${data.profiles.map((p) => `<div class="route-row"><strong>${esc(p.name)}</strong><span>Match ${esc(p.reference_field)} · v${p.revision}</span>${admin && p.custom ? button("Edit", `data-route-command="profile" data-id="${esc(p.id)}"`) : ""}</div>`).join("")}</section>
      <section class="panel"><h2>Recent events</h2><p>Open an event to view its data, source, and routing decisions.</p>${
        data.events
          .map(
            (e) =>
              `<details data-id="${esc(e.id)}" ${open.has(e.id) ? "open" : ""}><summary>${esc(e.type)} · ${esc(e.source)} · ${esc(date(e.created))} ${e.routes.map((r) => badge(r.state)).join(" ")}</summary>${e.case_id ? button("Open case", `data-case="${esc(e.case_id)}"`) : ""}${e.routes
                .filter((r) => admin && r.state === "failed")
                .map((r) =>
                  button(
                    "Retry " + esc(r.config.target),
                    `data-route-command="retry" data-id="${esc(r.id)}"`,
                  ),
                )
                .join("")}<pre>${esc(pretty(e))}</pre></details>`,
          )
          .join("") || "<p>Waiting for the first event.</p>"
      }</section></div>`;
  }
  async function click(el) {
    const {
      routeCommand: command,
      id,
      inspectDelivery,
      callbackStep,
      callbackRun,
    } = el.dataset;
    if (inspectDelivery) {
      const record = await api("/v1/deliveries/" + inspectDelivery);
      dialog("Delivery attempts", `<pre>${esc(pretty(record))}</pre>`, true);
    }
    if (callbackStep) {
      const path =
        "/runs/" + callbackRun + "/steps/" + callbackStep + "/callback";
      form(
        "Submit callback",
        `<p>POST /v1/business${esc(path)}</p>` +
          field("Response", area("callback-data", {})),
        "Resume workflow",
        async () => {
          await request(path, json(JSON.parse($("#callback-data").value)));
          await openRun(callbackRun);
        },
      );
    }
    if (command === "subscription")
      subscription(state.routing.subscriptions.find((x) => x.id === id));
    if (command === "profile")
      profile(state.routing.profiles.find((x) => x.id === id));
    if (command === "import") upload();
    if (command === "retry") {
      await request("/routes/" + id + "/retry", json({}));
      await refresh();
    }
    if (command === "examples") {
      await request("/examples/install", json({}));
      toast("Open Workflows to run the shipment and security examples.");
      await refresh();
    }
  }
  return { paint, click, deliveries };
}
