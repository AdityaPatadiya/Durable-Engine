// Review evidence always comes from the server, including after edits.
export function intelligenceView({
  state,
  services,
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
}) {
  function overview() {
    const reports = state.documents.map((d) => d.validation);
    const counts = [
      ["AI-assisted", (v) => v.ai?.suggestions?.length],
      ["Verified PDFs", (v) => v.authenticity?.state === "verified"],
      ["High risk", (v) => v.risk?.level === "high"],
      ["Signature blocked", (v) => v.authenticity?.blocked],
    ];
    return `<section class="panel ws-card ap-overview screening-overview">
   <header><div><h2>Document screening</h2><p>${state.summary?.invoice_ai_ready ? "Local AI is ready for unfamiliar invoices." : "Local AI model unavailable. Standard extraction is active."} ${reports.length} recent upload${reports.length === 1 ? "" : "s"}</p></div>
   ${button("Trusted issuers", 'data-issuers="open"')}</header>
   <div class="ap-counts">${counts.map(([title, test]) => `<span><strong>${reports.filter(test).length}</strong>${title}</span>`).join("")}</div>${services.summary()}</section>`;
  }
  function labels(v) {
    return `<div class="screening-labels">${v.gst ? badge("GST_" + v.gst.state) : ""}${v.ai?.suggestions?.length ? badge("AI_assisted") : ""}${v.authenticity ? badge(v.authenticity.state) : ""}${v.risk?.score ? badge(v.risk.level + "_risk") : ""}</div>`;
  }
  function review(v) {
    const { ai, risk, authenticity: a } = v;
    if (!a || !risk) return "";
    const suggestions = ai?.suggestions || [];
    const states = {
      standard: "Standard extraction",
      unavailable: "AI model unavailable",
      analyzed: "No confident label matches",
      failed: "AI extraction unavailable",
    };
    return `<section class="screening-review panel ws-card">${services.gst(v)}
   <div><h3>PDF signature ${badge(a.state)}</h3><p>${esc(a.message)}</p>
   ${a.fingerprint ? `<details><summary>Signer details</summary><p>${esc(a.subject)}<br>Issuer · ${esc(a.issuer)}<br>Expires · ${esc(date(a.expires))}</p><code>SHA-256 · ${esc(a.fingerprint)}</code><p>Only the original file is covered. Review field edits separately.</p></details>` : ""}</div>
   <div><h3>Risk screening ${badge(risk.level + "_risk")}</h3>
   <p>${risk.score}/100 rule score · ${risk.signals.length ? "Review these signals" : "No signals detected"}</p>
   ${risk.signals.map((s) => `<p><b>+${s.points}</b> ${esc(s.message)}</p>`).join("")}
   ${risk.acknowledged_by ? `<p>Reviewed by ${esc(risk.acknowledged_by)}</p>` : ""}</div>
   ${
     ai
       ? `<div class="screening-ai">${
           suggestions.length
             ? `<details id="ai-evidence"><summary>Local AI · ${suggestions.length} suggestions</summary>
   <p>MiniLM label similarity shows how closely the wording matched. Check values against the original before approval.</p>
   <div class="table-scroll ap-table"><table><thead><tr><th>Source label</th><th>Field</th><th>Suggested value</th><th>Similarity</th></tr></thead><tbody>${suggestions.map((s) => `<tr><td>${esc(s.label)}</td><td>${esc(s.field.replaceAll("_", " "))}</td><td>${esc(s.value)}</td><td>${Math.round(s.similarity * 100)}%</td></tr>`).join("")}</tbody></table></div></details>`
             : esc(states[ai.state] || "Review extracted fields")
         } </div>`
       : ""
   }
  </section>`;
  }
  function gate(panel, v) {
    const approve = panel.querySelector("#approve-document");
    if (!approve) return;
    approve.disabled = !v.valid || v.risk?.requires_acknowledgement === true;
    if (!v.valid || !v.risk?.requires_acknowledgement) return;
    const target = panel.querySelector("#invoice-validation");
    const allowed = ["admin", "manager"].includes(state.identity.role);
    target.insertAdjacentHTML(
      "beforeend",
      `<div class="ap-alert">${allowed ? '<label class="screening-option"><input type="checkbox" required id="risk-ack">I independently checked the high-risk signals and recorded my findings in the review note.</label>' : "A manager or administrator must review these signals before approval."}</div>`,
    );
    if (allowed) {
      const box = target.querySelector("#risk-ack");
      box.onchange = () => {
        approve.disabled = !box.checked;
      };
    }
  }
  async function issuers() {
    const { issuers: entries } = await request("/document-issuers");
    const admin = state.identity.role === "admin";
    const panel = dialog(
      "Trusted issuers",
      `<div class="issuer-settings"><p>Confirm the supplier’s certificate through a separate trusted channel. Only an exact signing certificate match verifies a single signed PDF. Checks run offline.</p>
    ${
      entries
        .map(
          (
            p,
            i,
          ) => `<article class="ws-card panel"><header><strong>${esc(p.partner_id)}</strong>${badge(!p.enabled ? "disabled" : p.expires * 1000 < Date.now() ? "expired" : "active")}${admin ? button("Edit", `type="button" data-policy="${i}"`) : ""}</header>
    <p>${esc(p.subject)} · Expires ${esc(date(p.expires))}<br>${p.require_signed ? "Signed PDF required" : "Unsigned uploads allowed"}</p><code>SHA-256 · ${esc(p.fingerprint)}</code></article>`,
        )
        .join("") ||
      "<p>No certificates registered. Unsigned documents are allowed by default.</p>"
    }
    ${
      admin
        ? `<form id="issuer-form"><h3>Add a supplier certificate</h3>
     ${field("Partner ID", '<input name="partner_id" required maxlength="100">')}
     ${field("Public X.509 certificate (PEM)", '<textarea name="certificate_pem" maxlength="16384" required rows="5" placeholder="-----BEGIN CERTIFICATE-----" spellcheck="false"></textarea>')}
     <small>Never paste a private key. When editing, leave the certificate blank to keep the current one.</small>
     <label class="screening-option"><input type="checkbox" name="enabled" checked>Trust this certificate</label>
     <label class="screening-option"><input type="checkbox" name="require_signed">Require a signed PDF for all documents from this partner, including pending uploads</label>
     <button class="button button-primary" type="submit">Save issuer policy</button></form>`
        : ""
    }</div>`,
    );
    if (!admin) return;
    const form = panel.querySelector("form");
    let version = 0;
    panel.querySelectorAll("[data-policy]").forEach(
      (el) =>
        (el.onclick = () => {
          const entry = entries[el.dataset.policy];
          version = entry.version;
          form.querySelector("h3").textContent = "Update supplier certificate";
          form.elements.partner_id.value = entry.partner_id;
          form.elements.partner_id.readOnly = true;
          form.elements.enabled.checked = entry.enabled;
          form.elements.require_signed.checked = entry.require_signed;
          form.elements.certificate_pem.required = false;
          form.elements.certificate_pem.value = "";
          form.elements.certificate_pem.focus();
        }),
    );
    form.onsubmit = async (event) => {
      event.preventDefault();
      const data = Object.fromEntries(new FormData(form));
      if (data.certificate_pem.includes("PRIVATE KEY")) {
        errorIn(panel, new Error("Only paste a public certificate."));
        return;
      }
      try {
        await request(
          "/document-issuers",
          json({
            ...data,
            version,
            enabled: form.elements.enabled.checked,
            require_signed: form.elements.require_signed.checked,
          }),
        );
        panel.close();
        toast("Issuer policy saved.");
        await refresh();
      } catch (error) {
        errorIn(panel, error);
      }
    };
  }
  return { overview, labels, review, gate, issuers };
}
