/* Native visual DAG editor. Stored graphs are the same contracts the runner executes. */
import { resizePanel } from "./panels.js";

export function createWorkflowBuilder({
  api,
  toast,
  esc,
  icon,
  dialog,
  onSaved,
  applications,
  catalog,
  routing,
  workflows,
}) {
  let draft = null,
    selected = null,
    target = null;
  let releasePanel, nodeObserver;
  const clone = (value) => structuredClone(value);
  const $ = (selector) => document.querySelector(selector);
  const slug = (value) =>
    value
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-|-$/g, "")
      .slice(0, 50) || "step";
  const parse = (value) =>
    value === "true"
      ? true
      : value === "false"
        ? false
        : value !== "" && Number.isFinite(Number(value))
          ? Number(value)
          : value;
  const fullRef = /^\{\{\s*([\w.-]+)\s*\}\}$/;
  const options = (values, selectedValue) =>
    values
      .map(
        ([value, label]) =>
          `<option value="${esc(value)}" ${String(value) === String(selectedValue) ? "selected" : ""}>${esc(label)}</option>`,
      )
      .join("");
  const field = (label, contents) =>
    `<label class="field-label">${label}${contents}</label>`;
  const app = (id) => applications().find((item) => item.id === id);
  const extra = {
    trigger: "Event trigger",
    publish: "Publish event",
    fanout: "Fan out to pipeline",
    join: "Join results",
    wait: "Wait",
    callback: "Wait for callback",
    transform: "Transform fields",
    subworkflow: "Run child workflow",
    verification: "Verify fields",
    compensation: "Compensating action",
  };
  const hasBindings = [
    "set",
    "publish",
    "fanout",
    "transform",
    "subworkflow",
    "verification",
  ];
  function extras(node) {
    const kind = node.kind;
    const select = (title, key, choices) =>
      field(
        title,
        `<select id="extra-${key}" required>${options(choices, node[key])}</select>`,
      );
    const config = routing();
    const other = draft.steps.filter((n) => n.id !== node.id);
    let html = "";
    if (["trigger", "fanout"].includes(kind))
      html += select(
        "Pipeline",
        "pipeline",
        (kind === "trigger"
          ? ["internal", ...config.pipelines]
          : config.pipelines
        ).map((x) => [x, x]),
      );
    if (["trigger", "publish", "fanout"].includes(kind))
      html += field(
        "Event type",
        `<input id="extra-event_type" value="${esc(node.event_type || "")}" required placeholder="shipment.reviewed">`,
      );
    if (["verification", "document"].includes(kind))
      html += select(
        "Verification profile",
        "profile",
        config.profiles.map((p) => [p.id, p.name]),
      );
    if (kind === "verification")
      html += field(
        "Expected reference (optional)",
        `<input id="extra-reference" placeholder="{{input.reference}}" value="${esc(node.reference || "")}">`,
      );
    if (["wait", "callback"].includes(kind))
      html += field(
        kind === "wait" ? "Wait in seconds" : "Deadline in seconds",
        `<input id="extra-seconds" value="${node.seconds || 60}" type="number" min="0.01" step="any" required>`,
      );
    if (kind === "callback")
      html +=
        field(
          "Callback account (optional)",
          `<input id="extra-callback_actor" placeholder="Admins only" value="${esc(node.callback_actor || "")}">`,
        ) +
        field(
          "Callback JSON Schema",
          `<textarea id="callback-schema" rows="5">${esc(JSON.stringify(node.callback_schema || { type: "object" }, null, 2))}</textarea>`,
        );
    if (kind === "subworkflow")
      html += select(
        "Workflow",
        "workflow",
        workflows()
          .filter((w) => w.id !== draft.id)
          .map((w) => [w.id, w.name]),
      );
    if (kind === "compensation") {
      html += select(
        "Undo completed action",
        "compensate",
        other.filter((n) => n.kind === "action").map((n) => [n.id, n.name]),
      );
      html += select(
        "If this step fails",
        "on_failure",
        other.map((n) => [n.id, n.name]),
      );
    }
    if (kind === "join")
      html +=
        "<p>Collect the results of all selected dependencies by step ID.</p>";
    if (kind === "transform")
      for (const key of Object.keys(node.inputs || {})) {
        html += field(
          "Convert " + esc(key),
          `<select data-transform="${esc(key)}">${options(
            [
              "",
              "string",
              "integer",
              "number",
              "boolean",
              "strip",
              "upper",
              "lower",
              "json",
            ].map((x) => [x, x || "Unchanged"]),
            node.transforms?.[key],
          )}</select>`,
        );
      }
    return html;
  }
  function outputFields(node) {
    if (node.kind === "document" && node.profile && node.profile !== "invoice")
      return [
        "document_id",
        ...Object.keys(
          routing().profiles.find((p) => p.id === node.profile)?.field_schema
            .properties || {},
        ),
      ];
    if (node.kind === "callback")
      return Object.keys(node.callback_schema?.properties || {});
    if (node.kind === "publish") return ["event_id", "type"];
    if (node.kind === "subworkflow") return ["run_id", "steps"];
    if (node.kind === "verification") return ["fields", "validation"];
    if (node.kind === "join") return node.depends_on;
    if (node.kind === "transform") return Object.keys(node.inputs || {});

    if (node.kind === "condition") return ["matched"];
    if (node.kind === "approval") return ["approved", "reviewer"];
    if (node.kind === "document")
      return [
        "document_id",
        "invoice_number",
        "po_number",
        "supplier_id",
        "total",
        "currency",
        "items",
      ];
    if (node.kind === "set") return Object.keys(node.inputs);
    return (
      catalog()?.[app(node.connection)?.profile]?.operations?.[node.operation]
        ?.outputs || []
    );
  }
  function references(node) {
    const values = [["input", "Entire workflow input"]];
    for (const key of Object.keys(draft.input_schema.properties || {}))
      values.push(["input." + key, "Input · " + key]);
    for (const other of draft.steps.filter((item) => item.id !== node.id)) {
      values.push(["steps." + other.id, other.name + " · Entire result"]);
      for (const key of outputFields(other))
        values.push([
          "steps." + other.id + "." + key,
          other.name + " · " + key,
        ]);
    }
    values.push(["case.id", "Business case ID"], ["run.id", "Workflow run ID"]);
    return values;
  }
  function bindings(node) {
    const metadata =
      catalog()?.[app(node.connection)?.profile]?.operations?.[node.operation];
    const keys = [
      ...new Set([
        ...(metadata?.fields || []),
        ...Object.keys(node.inputs || {}),
      ]),
    ];
    return keys
      .map((key) => {
        const value =
          node.inputs?.[key] ??
          (Object.hasOwn(draft.sample_input, key) ? `{{input.${key}}}` : "");
        const reference = typeof value === "string" && value.match(fullRef);
        const refs = references(node);
        if (reference && !refs.some(([path]) => path === reference[1]))
          refs.push([reference[1], reference[1]]);
        return `<div class="binding-row" data-binding="${esc(key)}"><label>${esc(key)}</label><select class="binding-mode" aria-label="Value source for ${esc(key)}"><option value="literal" ${reference ? "" : "selected"}>Fixed value</option><option value="reference" ${reference ? "selected" : ""}>From input or step</option></select><input class="binding-literal" aria-label="Fixed value for ${esc(key)}" value="${esc(typeof value === "object" ? "" : value)}" ${reference ? "hidden" : ""}><select class="binding-reference" aria-label="Binding for ${esc(key)}" ${reference ? "" : "hidden"}>${options(refs, reference?.[1])}</select></div>`;
      })
      .join("");
  }
  function sidePanel() {
    const node = draft.steps.find((item) => item.id === selected);
    if (!node)
      return '<div class="builder-help"><h3>Select a step</h3><p>Choose a block to edit it. Drag its handle to arrange the canvas. Add dependencies to connect its inputs to earlier results.</p></div>';
    const conditions = draft.steps.filter(
      (item) => item.kind === "condition" && item.id !== node.id,
    );
    let branch = "";
    if (
      node.when?.path?.startsWith("steps.") &&
      typeof node.when.value === "boolean"
    )
      branch = node.when.path.split(".")[1] + ":" + node.when.value;
    const connection = app(node.connection);
    const operations = {
      ...(catalog()?.[connection?.profile]?.operations || {}),
      ...Object.fromEntries(
        Object.keys(connection?.operations || {}).map((name) => [
          name,
          { name, fields: [], outputs: [] },
        ]),
      ),
    };
    const editable = node.editable_fields || [];
    return `<form id="node-form"><div class="builder-property-title"><span class="step-kind">${esc(node.kind)}</span><button type="button" class="text-button danger-text" id="remove-node">Remove step</button></div>
      ${field("Step name", `<input id="node-name" value="${esc(node.name)}" required maxlength="100">`)}
      <fieldset class="dependency-fields"><legend>Wait for these steps</legend>${
        draft.steps
          .filter((other) => other.id !== node.id)
          .map(
            (other) =>
              `<label><input type="checkbox" name="dependency" value="${esc(other.id)}" ${node.depends_on.includes(other.id) ? "checked" : ""}>${esc(other.name)}</label>`,
          )
          .join("") || "<p>This is the first step.</p>"
      }</fieldset>
      ${field(
        "Run on this branch",
        `<select id="node-branch">${options(
          [
            ["", "Always after dependencies"],
            ...conditions.flatMap((item) => [
              [item.id + ":true", item.name + " · Yes"],
              [item.id + ":false", item.name + " · No"],
            ]),
          ],
          branch,
        )}</select>`,
      )}
      ${
        node.kind === "condition"
          ? `<h3>Decision rule</h3>${field(
              "Value to check",
              `<input id="condition-path" list="rule-paths" value="${esc(node.condition?.path || "input.amount")}" required><datalist id="rule-paths">${references(
                node,
              )
                .map(
                  ([value, label]) =>
                    `<option value="${esc(value)}">${esc(label)}</option>`,
                )
                .join("")}</datalist>`,
            )}${field(
              "Comparison",
              `<select id="condition-op">${options(
                [
                  ["eq", "Equals"],
                  ["ne", "Does not equal"],
                  ["gt", "Greater than"],
                  ["gte", "At least"],
                  ["lt", "Less than"],
                  ["lte", "At most"],
                  ["contains", "Contains"],
                  ["exists", "Exists"],
                ],
                node.condition?.op || "gt",
              )}</select>`,
            )}${field("Compare with", `<input id="condition-value" value="${esc(node.condition?.value ?? 50000)}">`)}`
          : ""
      }
      ${
        ["action", "compensation"].includes(node.kind)
          ? `${field(
              "Application",
              `<select id="node-connection">${options(
                applications().map((item) => [item.id, item.name]),
                node.connection,
              )}</select>`,
            )}${field(
              "Action",
              `<select id="node-operation">${options(
                Object.entries(operations).map(([id, operation]) => [
                  id,
                  operation.name,
                ]),
                node.operation,
              )}</select>`,
            )}<h3>Action inputs</h3><div id="node-bindings">${bindings(node)}</div><button type="button" class="text-button" id="add-binding">Add input field</button>`
          : ""
      }
      ${
        node.kind === "approval"
          ? `${field("Review title", `<input id="node-title" value="${esc(node.title || node.name)}">`)}${field(
              "Reviewer role",
              `<select id="node-reviewer">${options(
                [
                  ["manager", "Manager"],
                  ["operator", "Operator"],
                ],
                node.reviewer_role || "manager",
              )}</select>`,
            )}<h3>Fields the reviewer may edit</h3><div id="editable-fields">${editable.map((item) => editableRow(item)).join("")}</div><button type="button" class="text-button" id="add-editable">Add editable field</button>`
          : ""
      }
      ${node.kind === "document" ? `${field("Request title", `<input id="node-title" value="${esc(node.title || "Upload a document")}" required>`)}${field("Partner", `<input id="document-partner" value="${esc(node.partner || "{{input.partner_id}}")}" required>`)}${field("Reference to match", `<input id="document-po" value="${esc(node.po_number || "{{input.po_number}}")}" required>`)}<p class="footnote">The partner uploads through the portal. Reviewed, matching fields become this step's result.</p>` : ""}
      ${hasBindings.includes(node.kind) ? `<h3>Prepared values</h3><div id="node-bindings">${bindings(node)}</div><button type="button" class="text-button" id="add-binding">Add value</button>` : ""}
      ${extras(node)}<p id="node-error" class="form-error" hidden></p><button class="button button-primary" type="submit">Apply step changes</button></form>`;
  }
  function editableRow(item = {}) {
    return `<div class="editable-row"><input class="editable-path" aria-label="Editable input field" placeholder="Input field, e.g. destination" value="${esc(item.path || "")}" required><select class="editable-type">${options(
      [
        ["string", "Text"],
        ["number", "Number"],
        ["integer", "Integer"],
        ["boolean", "Yes / no"],
      ],
      item.type || "string",
    )}</select><label><input class="editable-required" type="checkbox" ${item.required ? "checked" : ""}>Required</label><button class="text-button" type="button" data-remove-editable>Remove</button></div>`;
  }
  function readBindings(node) {
    const previous = node.inputs;
    node.inputs = {};
    for (const row of document.querySelectorAll(
      "#node-bindings .binding-row",
    )) {
      const key = row.dataset.binding;
      node.inputs[key] =
        row.querySelector(".binding-mode").value === "reference"
          ? `{{${row.querySelector(".binding-reference").value}}}`
          : parse(row.querySelector(".binding-literal").value);
      if (
        typeof previous?.[key] === "object" &&
        row.querySelector(".binding-mode").value === "literal" &&
        row.querySelector(".binding-literal").value === ""
      )
        node.inputs[key] = previous[key];
      const match =
        typeof node.inputs[key] === "string" && node.inputs[key].match(fullRef);
      if (match?.[1].startsWith("steps.")) {
        const dependency = match[1].split(".")[1];
        if (!node.depends_on.includes(dependency))
          node.depends_on.push(dependency);
      }
    }
  }
  function applyNode(render = true) {
    const node = draft.steps.find((item) => item.id === selected);
    if (!node || !$("#node-form")) return;
    node.name = $("#node-name").value.trim();
    node.depends_on = [
      ...document.querySelectorAll('input[name="dependency"]:checked'),
    ].map((item) => item.value);
    const branch = $("#node-branch").value;
    if (branch) {
      const [id, value] = branch.split(":");
      node.when = {
        path: `steps.${id}.matched`,
        op: "eq",
        value: value === "true",
      };
      if (!node.depends_on.includes(id)) node.depends_on.push(id);
    } else node.when = null;
    if (node.kind === "condition")
      node.condition = {
        path: $("#condition-path").value,
        op: $("#condition-op").value,
        value: parse($("#condition-value").value),
      };
    if (["action", "compensation"].includes(node.kind)) {
      node.connection = $("#node-connection").value;
      node.operation = $("#node-operation").value;
      readBindings(node);
    }
    if (hasBindings.includes(node.kind)) readBindings(node);
    for (const key of [
      "pipeline",
      "event_type",
      "callback_actor",
      "reference",
      "seconds",
      "workflow",
      "profile",
      "compensate",
      "on_failure",
    ]) {
      const control = $("#extra-" + key);
      if (control)
        node[key] = key === "seconds" ? Number(control.value) : control.value;
    }
    if (node.kind === "compensation")
      node.depends_on = [
        ...new Set(
          [...node.depends_on, node.compensate, node.on_failure].filter(
            Boolean,
          ),
        ),
      ];
    if (node.kind === "transform")
      node.transforms = Object.fromEntries(
        [...document.querySelectorAll("[data-transform]")]
          .filter((x) => x.value)
          .map((x) => [x.dataset.transform, x.value]),
      );
    if (node.kind === "callback") {
      try {
        node.callback_schema = JSON.parse($("#callback-schema").value);
        $("#callback-schema").setCustomValidity("");
      } catch {
        $("#callback-schema").setCustomValidity("Enter a valid JSON schema");
        $("#callback-schema").reportValidity();
        return false;
      }
    }
    if (node.kind === "trigger") {
      $("#workflow-trigger").value = node.pipeline;
      $("#workflow-trigger-types").value = node.event_type;
    }
    if (["approval", "document"].includes(node.kind))
      node.title = $("#node-title").value;
    if (node.kind === "approval") {
      node.reviewer_role = $("#node-reviewer").value;
      node.editable_fields = [
        ...document.querySelectorAll(".editable-row"),
      ].map((row) => ({
        path: row.querySelector(".editable-path").value.trim(),
        type: row.querySelector(".editable-type").value,
        label: row.querySelector(".editable-path").value.trim(),
        required: row.querySelector(".editable-required").checked,
      }));
    }
    if (node.kind === "document") {
      node.partner = $("#document-partner").value;
      node.po_number = $("#document-po").value;
    }
    if (render) paint();
  }
  function graph() {
    const positions = Object.fromEntries(
      draft.steps.map((node, index) => [
        node.id,
        Number.isFinite(node.position?.x) && Number.isFinite(node.position?.y)
          ? node.position
          : { x: 40 + (index % 4) * 285, y: 50 + Math.floor(index / 4) * 165 },
      ]),
    );
    const width = Math.max(
      1160,
      ...Object.values(positions).map((p) => p.x + 260),
    );
    const height = Math.max(
      460,
      ...Object.values(positions).map((p) => p.y + 155),
    );
    const edges = draft.steps
      .flatMap((node) =>
        node.depends_on
          .filter((id) => positions[id])
          .map(
            (id) =>
              `<g data-from="${esc(id)}" data-to="${esc(node.id)}"><path/><circle r="3"/></g>`,
          ),
      )
      .join("");
    return `<div class="workflow-world" style="width:${width}px;height:${height}px"><svg class="workflow-edges" width="100%" height="100%" aria-label="Step dependencies">${edges}</svg>${draft.steps
      .map((node) => {
        const p = positions[node.id];
        return `<article class="workflow-node kind-${node.kind} ${selected === node.id ? "selected" : ""}" data-node="${esc(node.id)}" tabindex="0" role="button" aria-label="Edit ${esc(node.name)}" style="left:${p.x}px;top:${p.y}px"><div class="node-drag-handle" data-drag="${esc(node.id)}" title="Drag to arrange"><span>${icon(node.kind === "approval" ? "check-circle" : node.kind === "document" ? "file" : node.kind === "condition" ? "branch" : "bolt")}${esc(node.kind)}</span><span>⠿</span></div><strong>${esc(node.name)}</strong><small>${esc(["action", "compensation"].includes(node.kind) ? app(node.connection)?.name || node.connection : node.kind === "condition" ? node.condition?.path || "Choose a rule" : node.kind === "approval" ? "Human decision" : node.kind === "document" ? "Partner upload and review" : extra[node.kind] || "Prepare values")}</small></article>`;
      })
      .join("")}</div>`;
  }
  // Positions and SVG coordinates share the same unscrolled canvas origin.
  function connectNodes() {
    const elements = new Map(
      [...target.querySelectorAll("[data-node]")].map((el) => [
        el.dataset.node,
        el,
      ]),
    );
    const links = new Map();
    for (const group of target.querySelectorAll(".workflow-edges g")) {
      const { from, to } = group.dataset;
      const source = elements.get(from),
        destination = elements.get(to);
      const path = group.querySelector("path"),
        dot = group.querySelector("circle");
      const draw = () => {
        const x1 = source.offsetLeft + source.offsetWidth;
        const y1 = source.offsetTop + source.offsetHeight / 2;
        const x2 = destination.offsetLeft;
        const y2 = destination.offsetTop + destination.offsetHeight / 2;
        const bend = Math.min(90, Math.max(28, Math.abs(x2 - x1) * 0.55));
        path.setAttribute(
          "d",
          `M${x1},${y1} C${x1 + bend},${y1} ${x2 - bend},${y2} ${x2},${y2}`,
        );
        dot.setAttribute("cx", x2);
        dot.setAttribute("cy", y2);
      };
      for (const id of [from, to]) {
        if (!links.has(id)) links.set(id, []);
        links.get(id).push(draw);
      }
      draw();
    }
    const redraw = (id) => links.get(id)?.forEach((draw) => draw());
    // Opening the builder from Templates can render it before the tab is visible.
    nodeObserver?.disconnect();
    nodeObserver = new ResizeObserver((entries) => {
      for (const entry of entries) redraw(entry.target.dataset.node);
    });
    for (const element of elements.values()) nodeObserver.observe(element);
    return redraw;
  }
  function wire() {
    target.querySelectorAll("[data-node]").forEach((element) => {
      const select = (event) => {
        if (event.target.closest("[data-drag]")) return;
        applyNode(false);
        selected = element.dataset.node;
        paint();
      };
      element.onclick = select;
      element.onkeydown = (event) => {
        if (event.key === "Enter") {
          event.preventDefault();
          select(event);
        }
      };
    });
    const redraw = connectNodes();
    const canvas = $("#workflow-canvas");
    const world = canvas.querySelector(".workflow-world");
    target.querySelectorAll("[data-drag]").forEach((handle) => {
      handle.onpointerdown = (event) => {
        if (!event.isPrimary || event.button !== 0) return;
        event.preventDefault();
        const id = handle.dataset.drag;
        const node = draft.steps.find((n) => n.id === id);
        const element = handle.closest("[data-node]");
        const origin = world.getBoundingClientRect();
        const dx = event.clientX - origin.left - element.offsetLeft;
        const dy = event.clientY - origin.top - element.offsetTop;
        const clamp = (n) => Math.max(5, Math.min(2800, Math.round(n)));
        let pointer = event;
        const move = () => {
          const bounds = world.getBoundingClientRect();
          const x = clamp(pointer.clientX - bounds.left - dx);
          const y = clamp(pointer.clientY - bounds.top - dy);
          node.position = { x, y };
          element.style.left = x + "px";
          element.style.top = y + "px";
          // Never replace the captured element or reset the properties form during a drag.
          redraw(id);
        };
        const finish = (e) => {
          if (e.pointerId !== event.pointerId) return;
          canvas.removeEventListener("scroll", move);
          handle.onpointermove =
            handle.onpointerup =
            handle.onpointercancel =
            handle.onlostpointercapture =
              null;
          element.classList.remove("dragging");
          if (handle.hasPointerCapture(event.pointerId))
            handle.releasePointerCapture(event.pointerId);
          if (
            Number.isFinite(node.position?.x) &&
            Number.isFinite(node.position?.y)
          ) {
            world.style.width =
              Math.max(
                world.offsetWidth,
                node.position.x + element.offsetWidth + 40,
              ) + "px";
            world.style.height =
              Math.max(
                world.offsetHeight,
                node.position.y + element.offsetHeight + 24,
              ) + "px";
          }
        };
        handle.setPointerCapture(event.pointerId);
        element.classList.add("dragging");
        handle.onpointermove = (e) => {
          if (e.pointerId !== event.pointerId) return;
          pointer = e;
          move();
        };
        canvas.addEventListener("scroll", move);
        handle.onpointerup =
          handle.onpointercancel =
          handle.onlostpointercapture =
            finish;
      };
    });
    $("#callback-schema")?.addEventListener("input", (e) =>
      e.target.setCustomValidity(""),
    );
    $("#node-form")?.addEventListener("submit", (event) => {
      event.preventDefault();
      if (applyNode() === false) return;
      toast(
        "Step updated in this draft. Save the workflow revision when ready.",
      );
    });
    $("#remove-node")?.addEventListener("click", () => {
      if (draft.steps.find((n) => n.id === selected)?.kind === "trigger") {
        $("#workflow-trigger").value = "";
        $("#workflow-trigger-types").value = "";
      }
      draft.steps = draft.steps.filter((node) => node.id !== selected);
      for (const node of draft.steps) {
        node.depends_on = node.depends_on.filter((id) => id !== selected);
        if (node.when?.path?.startsWith(`steps.${selected}.`)) node.when = null;
      }
      selected = null;
      paint();
    });
    $("#node-connection")?.addEventListener("change", () => {
      const node = draft.steps.find((n) => n.id === selected);
      node.connection = $("#node-connection").value;
      node.operation =
        Object.keys({
          ...catalog()?.[app(node.connection)?.profile]?.operations,
          ...app(node.connection)?.operations,
        })[0] || "";
      node.inputs = {};
      paint();
    });
    $("#node-operation")?.addEventListener("change", () => {
      const node = draft.steps.find((n) => n.id === selected);
      node.operation = $("#node-operation").value;
      node.inputs = {};
      paint();
    });
    target.querySelectorAll(".binding-mode").forEach(
      (select) =>
        (select.onchange = () => {
          const row = select.closest(".binding-row");
          row.querySelector(".binding-literal").hidden =
            select.value !== "literal";
          row.querySelector(".binding-reference").hidden =
            select.value !== "reference";
        }),
    );
    $("#add-binding")?.addEventListener("click", () => {
      applyNode(false);
      const node = draft.steps.find((n) => n.id === selected);
      const name = $("#new-binding-name")?.value.trim();
      if (!name) {
        const input = document.createElement("input");
        input.id = "new-binding-name";
        input.placeholder = "New field name";
        input.className = "new-binding-name";
        $("#add-binding").before(input);
        input.focus();
        return;
      }
      if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(name)) {
        toast("Use a named input field.");
        return;
      }
      node.inputs[name] = "";
      paint();
    });
    $("#add-editable")?.addEventListener("click", () =>
      $("#editable-fields").insertAdjacentHTML("beforeend", editableRow()),
    );
    $("#editable-fields")?.addEventListener("click", (event) => {
      if (event.target.matches("[data-remove-editable]"))
        event.target.closest(".editable-row").remove();
    });
  }
  function paint() {
    $("#workflow-canvas").innerHTML = graph();
    $("#workflow-properties").innerHTML = sidePanel();
    for (const id of ["workflow-trigger", "workflow-trigger-types"])
      $("#" + id).disabled = draft.steps.some((n) => n.kind === "trigger");
    $("#workflow-step-count").textContent =
      `${draft.steps.length} steps · click a block to edit`;
    wire();
  }
  function addNode() {
    applyNode(false);
    const kind = $("#add-node-kind").value,
      name = {
        ...extra,
        condition: "New decision",
        action: "New action",
        approval: "New approval",
        document: "Request document",
        set: "Prepare values",
      }[kind];
    let id = slug(name),
      counter = 1;
    while (draft.steps.some((n) => n.id === id))
      id = slug(name) + "-" + counter++;
    const firstApp = applications()[0];
    const node = {
      id,
      name,
      kind,
      depends_on: selected && kind !== "trigger" ? [selected] : [],
      inputs: {},
      position: {
        x: 50 + (draft.steps.length % 4) * 285,
        y: 80 + Math.floor(draft.steps.length / 4) * 165,
      },
    };
    if (kind === "condition")
      node.condition = { path: "input.amount", op: "gt", value: 50000 };
    if (["action", "compensation"].includes(kind)) {
      node.connection = firstApp?.id || "";
      node.operation =
        Object.keys(catalog()?.[firstApp?.profile]?.operations || {})[0] || "";
    }
    if (kind === "approval") node.editable_fields = [];
    draft.steps.push(node);
    selected = id;
    paint();
  }
  function configureInputs() {
    applyNode(false);
    const fields = Object.entries(draft.input_schema.properties || {});
    const row = (key = "", schema = {}, value = "") =>
      `<div class="input-schema-row"><input class="schema-key" aria-label="Input name" value="${esc(key)}" placeholder="Field name" required><select class="schema-type">${options(
        [
          ["string", "Text"],
          ["number", "Number"],
          ["integer", "Integer"],
          ["boolean", "Yes / no"],
        ],
        schema.type || "string",
      )}</select><input class="schema-sample" aria-label="Sample value" value="${esc(value)}" placeholder="Example value"><label><input class="schema-required" type="checkbox" ${(draft.input_schema.required || []).includes(key) ? "checked" : ""}>Required</label><button type="button" data-remove-input class="text-button">Remove</button></div>`;
    const panel = dialog(
      "Workflow inputs",
      `<form id="schema-form"><p>Define the fields applications supply when starting this workflow.</p><div id="schema-rows">${fields.map(([key, schema]) => row(key, schema, draft.sample_input[key] ?? "")).join("")}</div><button type="button" class="text-button" id="schema-add">Add input field</button><button class="button button-primary" type="submit">Apply inputs</button></form>`,
    );
    panel.querySelector("#schema-add").onclick = () =>
      panel
        .querySelector("#schema-rows")
        .insertAdjacentHTML("beforeend", row());
    panel.onclick = (event) => {
      if (event.target.matches("[data-remove-input]"))
        event.target.closest(".input-schema-row").remove();
    };
    panel.querySelector("#schema-form").onsubmit = (event) => {
      event.preventDefault();
      const properties = {},
        required = [],
        sample = {};
      for (const item of panel.querySelectorAll(".input-schema-row")) {
        const key = item.querySelector(".schema-key").value.trim(),
          type = item.querySelector(".schema-type").value;
        if (
          !/^[A-Za-z_][A-Za-z0-9_]*$/.test(key) ||
          Object.hasOwn(properties, key)
        ) {
          toast("Input names must be unique named fields.");
          return;
        }
        properties[key] = { type };
        if (item.querySelector(".schema-required").checked) required.push(key);
        sample[key] =
          type === "string"
            ? item.querySelector(".schema-sample").value
            : parse(item.querySelector(".schema-sample").value);
      }
      draft.input_schema = { type: "object", properties, required };
      draft.sample_input = sample;
      panel.close();
      paint();
    };
  }
  async function open(definition, container) {
    draft = clone(definition);
    delete draft.revision;
    selected = draft.steps[0]?.id || null;
    target = container;
    target.innerHTML = `<section class="panel builder-panel"><div class="builder-toolbar"><div><input id="workflow-name" aria-label="Workflow name" value="${esc(draft.name)}" maxlength="100"><span id="workflow-step-count"></span></div><div class="builder-actions"><button class="button button-secondary" id="workflow-inputs">Input fields</button><select id="add-node-kind" aria-label="New step type">${options(
      [
        ["action", "Application action"],
        ["condition", "Condition"],
        ["approval", "Human approval"],
        ["document", "Partner document"],
        ["set", "Prepare values"],
        ...Object.entries(extra),
      ],
      "action",
    )}</select><button class="button button-secondary" id="add-node">${icon("plus")}Add step</button><button class="button button-primary" id="save-workflow">Save revision</button></div></div><div class="builder-settings">${field("Workflow ID", `<input id="workflow-id" value="${esc(draft.id)}" pattern="[a-z][a-z0-9_-]{0,63}" required>`)}${field("Business category", `<input id="workflow-category" value="${esc(draft.category || "general")}">`)}${field("Case reference", `<input id="workflow-case-key" value="${esc(draft.case_key)}">`)}${field("Automatic source pipeline", `<input id="workflow-trigger" value="${esc(draft.trigger?.pipeline || "")}" placeholder="Leave empty for manual runs">`)}${field("Event types", `<input id="workflow-trigger-types" value="${esc(draft.trigger?.event_types.join(", ") || "")}" placeholder="order.created">`)}</div><div class="builder-body"><div id="workflow-canvas" class="workflow-canvas" aria-label="Visual workflow graph"></div><div class="panel-resizer" id="properties-resizer" role="separator" tabindex="0" aria-orientation="vertical" aria-controls="workflow-properties" aria-label="Resize workflow properties" title="Drag to resize properties. Double-click to reset."></div><aside id="workflow-properties" class="workflow-properties"></aside></div><p class="form-error builder-error" id="workflow-save-error" role="alert" hidden></p></section>`;
    releasePanel?.();
    const properties = $("#workflow-properties");
    releasePanel = resizePanel($("#properties-resizer"), {
      key: "properties-width",
      panel: properties,
      direction: -1,
      initial: 340,
      min: 280,
      maximum: () =>
        Math.max(
          280,
          Math.min(540, properties.parentElement.clientWidth - 340),
        ),
    });
    paint();
    $("#add-node").onclick = addNode;
    $("#workflow-inputs").onclick = configureInputs;
    $("#save-workflow").onclick = async () => {
      if (applyNode(false) === false) return;
      draft.name = $("#workflow-name").value.trim();
      draft.id = $("#workflow-id").value.trim();
      draft.category = $("#workflow-category").value.trim();
      draft.case_key = $("#workflow-case-key").value.trim();
      draft.case_title = draft.case_key;
      const pipeline = $("#workflow-trigger").value.trim();
      draft.trigger = pipeline
        ? {
            pipeline,
            event_types: $("#workflow-trigger-types")
              .value.split(",")
              .map((v) => v.trim())
              .filter(Boolean),
          }
        : null;
      $("#save-workflow").disabled = true;
      try {
        const result = await api(
          "/v1/business/workflows/" + encodeURIComponent(draft.id),
          { method: "PUT", body: JSON.stringify(draft) },
        );
        $("#workflow-save-error").hidden = true;
        toast(`Saved workflow revision ${result.revision}.`);
        onSaved(result);
      } catch (error) {
        $("#workflow-save-error").textContent = error.message;
        $("#workflow-save-error").hidden = false;
      } finally {
        if ($("#save-workflow")) $("#save-workflow").disabled = false;
      }
    };
  }
  return {
    open,
    close: () => {
      releasePanel?.();
      nodeObserver?.disconnect();
      draft = null;
      selected = null;
      target = null;
    },
  };
}
