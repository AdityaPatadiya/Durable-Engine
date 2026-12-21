/* Native visual DAG editor. Stored graphs are the same contracts the runner executes. */
export function createWorkflowBuilder({
  api,
  toast,
  esc,
  icon,
  dialog,
  onSaved,
  applications,
  catalog,
}) {
  let draft = null,
    selected = null,
    target = null;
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
  function outputFields(node) {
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
    values.push(["case.id", "Business case ID"]);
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
        node.kind === "action"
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
      ${node.kind === "document" ? `${field("Request title", `<input id="node-title" value="${esc(node.title || "Upload an invoice")}" required>`)}${field("Partner", `<input id="document-partner" value="${esc(node.partner || "{{input.partner_id}}")}" required>`)}${field("Purchase order", `<input id="document-po" value="${esc(node.po_number || "{{input.po_number}}")}" required>`)}<p class="footnote">The partner uploads through the portal. Reviewed, matching fields become this step's result.</p>` : ""}
      ${node.kind === "set" ? `<h3>Prepared values</h3><div id="node-bindings">${bindings(node)}</div><button type="button" class="text-button" id="add-binding">Add value</button>` : ""}
      <p id="node-error" class="form-error" hidden></p><button class="button button-primary" type="submit">Apply step changes</button></form>`;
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
    if (node.kind === "action") {
      node.connection = $("#node-connection").value;
      node.operation = $("#node-operation").value;
      readBindings(node);
    }
    if (node.kind === "set") readBindings(node);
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
        node.position && Number.isFinite(node.position.x)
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
          .map((id) => {
            const from = positions[id],
              to = positions[node.id],
              x1 = from.x + 220,
              y1 = from.y + 45,
              x2 = to.x,
              y2 = to.y + 45;
            return `<path d="M${x1},${y1} C${x1 + 65},${y1} ${x2 - 65},${y2} ${x2},${y2}"/><circle cx="${x2}" cy="${y2}" r="3"/>`;
          }),
      )
      .join("");
    return `<div class="workflow-world" style="width:${width}px;height:${height}px"><svg class="workflow-edges" width="${width}" height="${height}" aria-label="Step dependencies">${edges}</svg>${draft.steps
      .map((node) => {
        const p = positions[node.id];
        return `<article class="workflow-node kind-${node.kind} ${selected === node.id ? "selected" : ""}" data-node="${esc(node.id)}" tabindex="0" role="button" aria-label="Edit ${esc(node.name)}" style="left:${p.x}px;top:${p.y}px"><div class="node-drag-handle" data-drag="${esc(node.id)}" title="Drag to arrange"><span>${icon(node.kind === "approval" ? "check-circle" : node.kind === "document" ? "file" : node.kind === "condition" ? "branch" : "bolt")}${esc(node.kind)}</span><span>⠿</span></div><strong>${esc(node.name)}</strong><small>${esc(node.kind === "action" ? app(node.connection)?.name || node.connection : node.kind === "condition" ? node.condition?.path || "Choose a rule" : node.kind === "approval" ? "Human decision" : node.kind === "document" ? "Partner upload and review" : "Prepare values")}</small></article>`;
      })
      .join("")}</div>`;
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
    target.querySelectorAll("[data-drag]").forEach(
      (handle) =>
        (handle.onpointerdown = (event) => {
          if (event.button !== 0) return;
          event.preventDefault();
          event.stopPropagation();
          const id = handle.dataset.drag,
            node = draft.steps.find((n) => n.id === id),
            element = target.querySelector(`[data-node="${id}"]`);
          const start = {
            x: parseFloat(element.style.left),
            y: parseFloat(element.style.top),
            clientX: event.clientX,
            clientY: event.clientY,
          };
          handle.setPointerCapture(event.pointerId);
          handle.onpointermove = (e) => {
            node.position = {
              x: Math.max(
                5,
                Math.min(2800, start.x + e.clientX - start.clientX),
              ),
              y: Math.max(
                5,
                Math.min(2800, start.y + e.clientY - start.clientY),
              ),
            };
            element.style.left = node.position.x + "px";
            element.style.top = node.position.y + "px";
          };
          handle.onpointerup = () => {
            handle.onpointermove = null;
            handle.onpointerup = null;
            paint();
          };
        }),
    );
    $("#node-form")?.addEventListener("submit", (event) => {
      event.preventDefault();
      applyNode();
      toast(
        "Step updated in this draft. Save the workflow revision when ready.",
      );
    });
    $("#remove-node")?.addEventListener("click", () => {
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
    $("#workflow-step-count").textContent =
      `${draft.steps.length} steps · click a block to edit`;
    wire();
  }
  function addNode() {
    applyNode(false);
    const kind = $("#add-node-kind").value,
      name = {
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
      depends_on: selected ? [selected] : [],
      inputs: {},
      position: {
        x: 50 + (draft.steps.length % 4) * 285,
        y: 80 + Math.floor(draft.steps.length / 4) * 165,
      },
    };
    if (kind === "condition")
      node.condition = { path: "input.amount", op: "gt", value: 50000 };
    if (kind === "action") {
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
      ],
      "action",
    )}</select><button class="button button-secondary" id="add-node">${icon("plus")}Add step</button><button class="button button-primary" id="save-workflow">Save revision</button></div></div><div class="builder-settings">${field("Workflow ID", `<input id="workflow-id" value="${esc(draft.id)}" pattern="[a-z][a-z0-9_-]{0,63}" required>`)}${field("Business category", `<input id="workflow-category" value="${esc(draft.category || "general")}">`)}${field("Case reference", `<input id="workflow-case-key" value="${esc(draft.case_key)}">`)}${field("Automatic source pipeline", `<input id="workflow-trigger" value="${esc(draft.trigger?.pipeline || "")}" placeholder="Leave empty for manual runs">`)}${field("Event types", `<input id="workflow-trigger-types" value="${esc(draft.trigger?.event_types.join(", ") || "")}" placeholder="order.created">`)}</div><div class="builder-body"><div id="workflow-canvas" class="workflow-canvas" aria-label="Visual workflow graph"></div><aside id="workflow-properties" class="workflow-properties"></aside></div><p class="form-error builder-error" id="workflow-save-error" role="alert" hidden></p></section>`;
    paint();
    $("#add-node").onclick = addNode;
    $("#workflow-inputs").onclick = configureInputs;
    $("#save-workflow").onclick = async () => {
      applyNode(false);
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
      draft = null;
      selected = null;
      target = null;
    },
  };
}
