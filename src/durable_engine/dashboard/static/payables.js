export function payablesView({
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
}) {
  const table = (head, rows) =>
    `<div class="table-scroll ap-table"><table><thead><tr>${head.map((x) => `<th>${x}</th>`).join("")}</tr></thead><tbody>${rows.join("")}</tbody></table></div>`;
  const tools = (label, id = "") =>
    button(icon("inbox") + label, `type="button" data-receive="${esc(id)}"`);
  const versionsButton = (id) =>
    `<button type="button" class="text-button ap-history" data-versions="${esc(id)}">Version history</button>`;
  function overview() {
    const invoices = state.documents.filter(
      (d) =>
        d.state === "needs_review" &&
        (d.validation.profile || "invoice") === "invoice",
    );
    return `<section class="panel ws-card ap-overview"><header><h2>Invoice checks</h2>${tools("Goods receipts")}</header><p>Compare orders, accepted goods and invoices before sending them to accounts. Counts cover the latest 200 uploads.</p><div class="ap-counts">${[
      ["Pending invoices", invoices.length],
      [
        "Waiting for goods",
        invoices.filter(
          (d) =>
            d.validation.three_way &&
            d.validation.three_way.status !== "received",
        ).length,
      ],
      [
        "Possible duplicates",
        invoices.filter((d) => d.validation.duplicates?.length).length,
      ],
      ["Ready for review", invoices.filter((d) => d.validation.valid).length],
    ]
      .map(([label, value]) => `<span><strong>${value}</strong>${label}</span>`)
      .join("")}</div></section>`;
  }
  function match(report) {
    const m = report.three_way;
    return `${report.duplicates?.length ? `<div class="ap-alert"><h3>${icon("alert")} Possible duplicate invoice</h3>${report.duplicates.map((item) => `<div class="ws-actions">${badge(item.state)}<span>${esc(item.reasons.join(" · "))}</span><button type="button" class="text-button" data-document="${esc(item.document_id)}">Inspect earlier invoice</button></div>`).join("")}<p>Approval is blocked. If the earlier upload needs correction, reject it before reviewing its replacement.</p></div>` : ""}
 ${
   m
     ? `<section class="panel ws-card ap-match"><header><h3>Three-way match · ${esc(report.matched_po)}</h3>${tools("Goods receipts", report.matched_po)}</header>
 ${table(
   [
     "SKU",
     "Ordered",
     "Received",
     "Invoiced",
     "PO price",
     "Invoice price",
     "Line check",
   ],
   m.lines.map(
     (l) =>
       `<tr class="${l.matched ? "" : "ap-issue"}"><td>${esc(l.sku)}</td><td>${l.ordered}</td><td>${l.received}</td><td>${l.invoiced}</td><td>${esc(l.po_price ?? "—")}</td><td>${esc(l.invoice_price ?? "—")}</td><td>${badge(l.matched ? "matched" : "mismatch")}</td></tr>`,
   ),
 )}
 <p>${m.receipt_ids.length ? "Active receipts · " + esc(m.receipt_ids.join(", ")) : "No accepted goods recorded yet."}</p></section>`
     : ""
 }`;
  }
  async function receive(id) {
    const { purchase_orders: orders } = await request("/purchase-orders");
    if (id && !orders.some((po) => po.id === id))
      orders.unshift({ id, partner_id: "" });
    const panel = dialog(
      "Goods receipts",
      orders.length
        ? `<div class="ws-stack">${field("Purchase order", `<select id="receipt-order">${orders.map((po) => `<option value="${esc(po.id)}" ${po.id === id ? "selected" : ""}>${esc(po.id)} · ${esc(po.partner_id)}</option>`).join("")}</select>`)}<div id="receipt-content">Loading quantities…</div></div>`
        : "<p>Create a purchase order before recording accepted goods.</p>",
      true,
      "receiving-dialog",
    );
    if (!orders.length) return;
    const select = panel.querySelector("select"),
      target = panel.querySelector("#receipt-content");
    const canReceive = state.identity.role !== "viewer";
    const canVoid = ["admin", "manager"].includes(state.identity.role);
    let changed = false;
    panel.addEventListener("close", () => {
      if (changed)
        document
          .querySelector("#business-dialog[open] #check-invoice")
          ?.click();
    });
    async function load() {
      const value = select.value;
      target.textContent = "Loading quantities…";
      panel.querySelector(".business-form-error")?.remove();
      try {
        const data = await request(
          "/goods-receipts?po_number=" + encodeURIComponent(value),
        );
        if (select.value !== value) return;
        const editable =
          canReceive && !data.billed && data.status !== "received";
        target.innerHTML = `<div class="ws-actions">${badge(data.status)}${data.billed ? badge("already_billed") : ""}<strong>${esc(data.partner_id)}</strong></div>
 <form id="receipt-form">
 <p>${editable ? "Enter only the quantity accepted in this delivery. Use zero for any item still in transit." : "Quantities include all active receipts for this purchase order."}</p>
 ${table(
   [
     "SKU",
     "Ordered",
     "Received",
     "Outstanding",
     ...(editable ? ["Accept now"] : []),
   ],
   data.items.map(
     (l, i) =>
       `<tr><td>${esc(l.sku)}</td><td>${l.ordered}</td><td>${l.received}</td><td>${l.remaining}</td>${editable ? `<td><input type="number" data-received="${i}" min="0" max="${l.remaining}" step="1" value="0" aria-label="Accept ${esc(l.sku)}" ${l.remaining ? "required" : "disabled"}></td>` : ""}</tr>`,
   ),
 )}
 ${editable ? `<div class="business-form-grid">${field("Goods receipt number", '<input name="receipt" required maxlength="100" pattern="[a-zA-Z0-9][a-zA-Z0-9_.\\-]*" placeholder="GRN-2026-018">')}${field("Receiving note (optional)", '<input name="note" maxlength="1000" placeholder="Delivery or inspection reference">')}</div><button type="submit" class="button button-primary">Record receipt</button>` : ""}</form>
 <h3>Receipt history</h3>${data.receipts.map((r, i) => `<article class="ap-receipt"><div class="ws-actions"><strong>${esc(r.id)}</strong>${badge(r.voided ? "voided" : "accepted")}<small>${esc(date(r.created))} · ${esc(r.actor)}</small></div><p>${r.items.map((l) => esc(l.sku) + " × " + l.quantity).join(" · ")}</p>${r.note ? `<p>${esc(r.note)}</p>` : ""}${r.voided ? `<p>Voided by ${esc(r.void_actor)} on ${esc(date(r.voided))} · ${esc(r.void_reason)}</p>` : canVoid && !data.billed ? `<details><summary>Void incorrect receipt</summary><form data-void="${i}">${field("Reason for voiding this receipt", '<input name="reason" required maxlength="1000">')}<button type="submit" class="button button-secondary">Confirm void</button></form></details>` : ""}</article>`).join("") || "<p>No receipts recorded.</p>"}`;
        target.onsubmit = async (e) => {
          e.preventDefault();
          const form = e.target,
            submit = form.querySelector("button[type=submit]");
          if (!submit || submit.disabled) return;
          submit.disabled = true;
          select.disabled = true;
          try {
            if (form.hasAttribute("data-void")) {
              const r = data.receipts[form.dataset.void];
              await request(
                "/goods-receipts/" + encodeURIComponent(r.id) + "/void",
                json({ reason: form.elements.reason.value }),
              );
              toast("Receipt voided.");
            } else {
              const items = [...form.querySelectorAll("[data-received]")]
                .map((el) => ({
                  sku: data.items[el.dataset.received].sku,
                  quantity: Number(el.value),
                }))
                .filter((x) => x.quantity > 0);
              if (!items.length)
                throw Error("Enter a received quantity for at least one item.");
              const result = await request(
                "/goods-receipts",
                json({
                  id: form.elements.receipt.value.trim(),
                  po_number: value,
                  partner_id: data.partner_id,
                  note: form.elements.note.value,
                  items,
                }),
              );
              toast(
                result.duplicate
                  ? "Receipt already recorded."
                  : "Goods receipt recorded.",
              );
            }
            changed = true;
            await Promise.all([refresh(), load()]);
          } catch (err) {
            errorIn(panel, err);
          } finally {
            submit.disabled = false;
            select.disabled = false;
          }
        };
      } catch (err) {
        target.textContent = err.message;
      }
    }
    select.onchange = load;
    await load();
  }
  const renderValue = (value) =>
    esc(typeof value === "string" ? value : JSON.stringify(value));
  const differences = (changes) =>
    changes.length
      ? table(
          ["Field", "Earlier", "Later", "Difference"],
          changes.map(
            (c) =>
              `<tr><td>${esc(c.path.join(" › "))}</td><td class="ap-before">${c.kind === "added" ? "—" : renderValue(c.before)}</td><td class="ap-after">${c.kind === "removed" ? "—" : renderValue(c.after)}</td><td>${badge(c.kind)}</td></tr>`,
          ),
        )
      : "<p>No extracted field differences.</p>";
  async function history(id) {
    const panel = dialog(
      "Document version history",
      '<div id="ap-versions">Loading submissions…</div>',
      true,
      "versions-dialog",
    );
    const target = panel.querySelector("#ap-versions");
    let generation = 0;
    async function show(current, baseline = "") {
      const token = ++generation;
      try {
        const data = await request(
          "/documents/" +
            current +
            "/versions?baseline=" +
            encodeURIComponent(baseline),
        );
        if (token !== generation) return;
        const versions = data.versions,
          idx = versions.findIndex((r) => r.id === current);
        const options = (list, selected) =>
          list
            .map(
              (v, i) =>
                `<option value="${esc(v.id)}" ${v.id === selected ? "selected" : ""}>v${i + 1} · ${esc(v.filename)} · ${esc(date(v.created))}</option>`,
            )
            .join("");
        const doc = versions[idx];
        target.innerHTML = `<div class="ws-stack"><div class="ap-pair">${field("Earlier submission", `<select id="ap-baseline" ${idx ? "" : "disabled"}>${idx ? options(versions.slice(0, idx), data.baseline) : "<option>First upload</option>"}</select>`)}${field("Selected submission", `<select id="ap-current">${options(versions, current)}</select>`)}</div>
 ${versions.some((v) => !v.original_available) ? "<p>Older reviewed uploads show the retained fields. Their original extraction was unavailable.</p>" : ""}
 ${idx ? `<section><h3>Submission changes · ${data.changes.length}</h3><p>${doc.sha256 === versions.find((v) => v.id === data.baseline)?.sha256 ? "Identical file contents" : "File contents differ"}</p>${differences(data.changes)}</section>` : "<p>This is the first submission in this history. Replacement uploads for the same request appear here.</p>"}
 ${["approved", "rejected"].includes(doc.state) ? `<section><h3>Reviewer edits to v${idx + 1}</h3>${differences(data.review_changes)}<p>${esc(doc.note)}</p></section>` : ""}
 <section><h3>All submissions</h3>${versions
   .map(
     (v, i) =>
       `<div class="ws-row"><strong>v${i + 1}</strong><span>${esc(v.filename)}<small>${esc(date(v.created))} · ${esc(v.actor)}</small></span>${badge(v.state)}${button("Download original", `type="button" data-original="${i}"`)}</div>`,
   )
   .reverse()
   .join("")}</section></div>`;
        target.querySelector("#ap-current").onchange = (e) =>
          show(e.target.value);
        target.querySelector("#ap-baseline").onchange = (e) =>
          show(current, e.target.value);
        target.onclick = (e) => {
          const btn = e.target.closest("[data-original]");
          if (btn) {
            const v = versions[btn.dataset.original];
            download("/documents/" + v.id + "/download", v.filename).catch(
              (error) => errorIn(panel, error),
            );
          }
        };
      } catch (e) {
        target.textContent = e.message;
      }
    }
    await show(id);
  }
  return { overview, match, tools, versionsButton, history, receive };
}
