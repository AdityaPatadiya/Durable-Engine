// Invoice audit: upload a purchase register, see money at risk and download the report.
// The page owns its DOM, so the business refresh loop never clears a result being read.
export function initAudit({ api, toast, escape: esc, icon }) {
  const page = document.querySelector("#page-audit");
  if (!page) return;
  const levels = {
    high: "Likely at risk",
    medium: "Worth checking",
    low: "For information",
  };
  const inr = (value) =>
    new Intl.NumberFormat("en-IN", {
      style: "currency",
      currency: "INR",
      maximumFractionDigits: 0,
    }).format(value || 0);
  const day = (value) =>
    value
      ? new Date(value + "T00:00:00").toLocaleDateString("en-IN", {
          day: "numeric",
          month: "short",
          year: "numeric",
        })
      : "";
  let file = null;
  let result = null;
  let level = "";

  page.innerHTML = `<div class="audit-stack">
  <section class="panel audit-intro"><div class="panel-header"><div><h2>Find money at risk in a purchase register</h2>
  <p>Export the Purchase Register for a period from TallyPrime (or your accounting software) as Excel or CSV and upload it here.
  Parakh looks for bills entered twice, invalid or missing supplier GSTINs and GST charged under the wrong head.
  The file is checked in memory and is not stored.</p></div></div>
  <form id="audit-form" class="audit-form">
   <label class="field-label">Purchase register (.xlsx or CSV)<input id="audit-file" type="file" accept=".xlsx,.xlsm,.csv,.txt"></label>
   <label class="field-label">Company name<input id="audit-company" type="text" maxlength="200" placeholder="Shown on the report"></label>
   <label class="field-label">Your company GSTIN <small>optional, used to check IGST against CGST and SGST</small><input id="audit-gstin" type="text" maxlength="15" placeholder="24ABCDE1234F1Z5" autocomplete="off"></label>
   <div class="audit-actions"><button class="button button-primary" type="submit" id="audit-run">${icon("search")}Run audit</button>
   <button class="button button-secondary" type="button" id="audit-sample">Try the sample register</button></div>
   <p class="form-error" id="audit-error" role="alert" hidden></p>
  </form></section>
  <div id="audit-result"></div></div>`;

  const $ = (selector) => page.querySelector(selector);
  const show = (error) => {
    $("#audit-error").textContent = error ? error.message || String(error) : "";
    $("#audit-error").hidden = !error;
  };

  async function run(mapping) {
    if (!file) throw new Error("Choose a purchase register file first.");
    const data = new FormData();
    data.append("file", file);
    data.append("company_name", $("#audit-company").value.trim());
    data.append("company_gstin", $("#audit-gstin").value.trim());
    if (mapping) data.append("mapping", JSON.stringify(mapping));
    $("#audit-run").disabled = true;
    try {
      result = await api("/v1/business/audit", { method: "POST", body: data });
      level = "";
      paint();
      $("#audit-result").scrollIntoView({ behavior: "smooth", block: "start" });
    } finally {
      $("#audit-run").disabled = false;
    }
  }

  function save(text, name, type) {
    const url = URL.createObjectURL(new Blob([text], { type }));
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = name;
    anchor.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  function slug() {
    const name = result.summary.company_name || "company";
    return name.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "") || "company";
  }

  function findingRow(f) {
    const entries = f.entries
      .slice(0, 8)
      .map(
        (x) =>
          `<li>Row ${x.row}${x.date ? " · " + esc(day(x.date)) : ""}${x.invoice_no ? " · Invoice " + esc(x.invoice_no) : ""}${x.voucher_no ? " · Voucher " + esc(x.voucher_no) : ""} · ${inr(x.total)}</li>`,
      )
      .join("");
    const more = f.entries.length > 8 ? `<li>and ${f.entries.length - 8} more</li>` : "";
    return `<tr><td><span class="audit-level audit-${esc(f.level)}">${levels[f.level]}</span></td>
     <td><strong>${esc(f.title)}</strong><small class="row-secondary">${esc(f.supplier)}</small><p>${esc(f.detail)}</p><p class="audit-action">${esc(f.action)}</p>
     <details><summary>Entries in the file</summary><ul>${entries}${more}</ul></details></td>
     <td class="audit-amount">${f.amount ? inr(f.amount) : "—"}</td></tr>`;
  }

  function columns() {
    const options = (field) => {
      const detected = result.mapping[field.id] || [];
      const label = (i) => result.columns[i]?.label || "Column " + (i + 1);
      const auto =
        detected.length > 1
          ? `<option value="auto" selected>${esc(detected.map(label).join(" + "))}</option>`
          : "";
      const choices = result.columns
        .filter((c) => String(c.label).trim())
        .map(
          (c) =>
            `<option value="${c.index}" ${detected.length === 1 && detected[0] === c.index ? "selected" : ""}>${esc(c.label)}</option>`,
        )
        .join("");
      return `<label class="field-label">${esc(field.label)}<select data-audit-field="${esc(field.id)}"><option value="">Not in this file</option>${auto}${choices}</select></label>`;
    };
    return `<details class="panel audit-columns"><summary>Columns used${result.header_row ? " · header on row " + result.header_row : ""}</summary>
     <p>Check that each field points at the right column. Change any that are wrong and run the audit again.</p>
     <div class="audit-column-grid">${result.fields.map(options).join("")}</div>
     <button class="button button-secondary" type="button" id="audit-rerun">Run again with these columns</button></details>`;
  }

  function paint() {
    if (!result) return;
    const s = result.summary;
    const shown = result.findings.filter((f) => !level || f.level === level);
    const period = s.period_from ? `${day(s.period_from)} to ${day(s.period_to)}` : "Dates not found";
    $("#audit-result").innerHTML = `<section class="panel audit-summary"><div class="panel-header"><div>
     <h2>${esc(s.company_name || "Audit result")}</h2><p>${esc(s.file)} · ${esc(period)} · ${s.rows_checked.toLocaleString("en-IN")} entries · ${s.suppliers.toLocaleString("en-IN")} suppliers · purchases of ${inr(s.purchase_value)}</p></div>
     <div class="audit-actions"><button class="button button-primary" type="button" id="audit-report">${icon("download")}Download report</button>
     <button class="button button-secondary" type="button" id="audit-csv">Findings CSV</button></div></div>
     <div class="audit-cards">
      <article class="audit-card audit-card-risk"><span>Likely at risk</span><strong>${inr(s.likely_at_risk)}</strong><small>${s.findings.high} findings</small></article>
      <article class="audit-card"><span>Worth checking</span><strong>${inr(s.worth_checking)}</strong><small>${s.findings.medium} findings</small></article>
      <article class="audit-card"><span>For information</span><strong>${s.findings.low}</strong><small>findings</small></article>
     </div>
     ${result.notes.length ? `<ul class="audit-notes">${result.notes.map((n) => `<li>${esc(n)}</li>`).join("")}</ul>` : ""}
     ${result.truncated ? '<p class="audit-notes">Showing the first 1,000 findings. The CSV has the rest.</p>' : ""}
    </section>
    <section class="panel"><div class="panel-header"><div><h2>Findings</h2><p>Flags for review, not conclusions. Confirm each one against the bill and your books. Row numbers are rows in the uploaded file.</p></div>
     <label class="select-label">Show<select id="audit-level"><option value="">All findings</option>${Object.entries(levels)
       .map(([key, label]) => `<option value="${key}" ${level === key ? "selected" : ""}>${label}</option>`)
       .join("")}</select></label></div>
     <div class="table-scroll"><table class="audit-table"><tbody>${shown.map(findingRow).join("") || '<tr><td>No findings at this level.</td></tr>'}</tbody></table></div></section>
    ${columns()}`;
  }

  page.addEventListener("change", (event) => {
    if (event.target.id === "audit-file") {
      file = event.target.files[0] || null;
      show(null);
    }
    if (event.target.id === "audit-level") {
      level = event.target.value;
      paint();
    }
  });
  page.addEventListener("submit", async (event) => {
    if (event.target.id !== "audit-form") return;
    event.preventDefault();
    show(null);
    try {
      await run();
    } catch (error) {
      show(error);
    }
  });
  page.addEventListener("click", async (event) => {
    const target = event.target.closest("button");
    if (!target) return;
    try {
      if (target.id === "audit-sample") {
        const token = sessionStorage.getItem("durable-token");
        const response = await fetch("/v1/business/audit/sample", {
          headers: token ? { Authorization: "Bearer " + token } : {},
        });
        if (!response.ok) throw new Error("The sample register could not be loaded.");
        file = new File([await response.blob()], "sample-purchase-register.csv", { type: "text/csv" });
        $("#audit-file").value = "";
        $("#audit-company").value = "Sabarmati Components (fictional)";
        $("#audit-gstin").value = "24AAJCS4402R1Z0";
        show(null);
        await run();
        toast("Sample register audited. Its companies and GSTINs are fictional.");
      }
      if (target.id === "audit-report")
        save(result.report_html, `invoice-audit-${slug()}.html`, "text/html");
      if (target.id === "audit-csv")
        save(result.findings_csv, `invoice-audit-${slug()}.csv`, "text/csv");
      if (target.id === "audit-rerun") {
        const mapping = {};
        page.querySelectorAll("[data-audit-field]").forEach((select) => {
          const field = select.dataset.auditField;
          if (select.value === "auto") mapping[field] = result.mapping[field];
          else if (select.value !== "") mapping[field] = [Number(select.value)];
        });
        await run(mapping);
        toast("Audit run again with your columns.");
      }
    } catch (error) {
      show(error);
      toast(error.message);
    }
  });
}
