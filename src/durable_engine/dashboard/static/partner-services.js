export function partnerServicesView({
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
}) {
  const base = "/partner-services";
  function summary() {
    if (state.identity?.role !== "admin") return "";
    const data = state.summary?.partner_services || {};
    return `<div class="service-summary ws-actions">
     ${button("Email &amp; GST", 'data-services="open"')}
     <span>Inbox · ${data.imap ? "IMAP configured" : "File import"}</span>
     <span>Decisions · ${data.smtp ? "SMTP configured" : "SMTP off"}${data.queued ? " · " + data.queued + " queued" : ""}</span>
     <span>GST · ${data.gst ? "ClearTax configured" : "Format only"}</span>
    </div>`;
  }
  function gst(v) {
    const g = v.gst;
    return g
      ? `<section class="service-gst"><h3>Supplier GSTIN ${badge(g.state)}</h3>
     <p>${esc(g.gstin || "Missing")} ${g.legal_name ? " · " + esc(g.legal_name) : ""}</p>
     <p>${esc(g.message)}${g.checked ? " Checked " + esc(date(g.checked)) : ""}</p></section>`
      : "";
  }
  async function open() {
    const data = await request(base);
    const refs = state.workspace?.open_requests || [];
    const ids = [
      ...new Set(
        [
          ...refs.map((r) => r.partner_id),
          ...state.cases.map((c) => c.partner_id),
        ].filter(Boolean),
      ),
    ];
    const controls = `<section class="panel ws-card service-panel">
      <header><h3>Supplier settings</h3>${button("New supplier", 'type="button" id="new-service"')}</header>
      <form id="partner-service-form">
      ${field("Partner ID", '<input name="partner_id" required maxlength="100" list="service-partners" placeholder="Partner on the request">')}
      <datalist id="service-partners">${ids.map((id) => `<option value="${esc(id)}"></option>`).join("")}</datalist>
      ${field("Supplier email", '<input name="email" type="email" maxlength="254" placeholder="billing@example.com">')}
      <label class="screening-option"><input name="receive_email" type="checkbox">Accept attachments from this address</label>
      <label class="screening-option"><input name="send_decisions" type="checkbox">Email approval and rejection decisions to this address</label>
      <small>${data.smtp ? "Only the decision, document ID and request reference are sent." : "SMTP is off. Opted-in decisions will queue until you connect it."}</small>
      ${field("Required supplier GSTIN", '<input name="gstin" minlength="15" maxlength="15" placeholder="Optional · 15 characters">')}
      <small>Entering a GSTIN blocks approval until ClearTax confirms an active matching registration. ${data.gst ? "" : "ClearTax is currently off."}</small>
      <button type="submit" class="button button-primary">Save settings</button>
      </form>
      <div id="service-partners-list">${data.partners
        .map(
          (
            p,
            i,
          ) => `<article><header><strong>${esc(p.partner_id)}</strong>${button("Edit", `data-service-edit="${i}"`)}</header>
      <p>${esc(p.email || "Email off")} · ${p.receive_email ? "Intake on" : "Intake off"} · ${p.send_decisions ? "Decisions on" : "Decisions off"}</p>
      ${p.gstin ? `<p>${esc(p.gstin)} ${badge(p.registration.state)} ${esc(p.registration.legal_name || "")}</p>${button("Check GST", `data-gst-check="${i}" ${data.gst ? "" : "disabled"}`)}` : ""}</article>`,
        )
        .join("")}</div>
    </section>`;
    const inbox = `<section class="panel ws-card service-panel"><header><h3>Incoming email</h3>${button("Check inbox", `id="check-mailbox" ${data.imap ? "" : "disabled"}`)}</header>
      <p>${data.imap ? "IMAP checks the dedicated folder every minute." : "IMAP is off. Import a saved email to try the same checks locally."} ${data.checked ? "Last check " + esc(date(data.checked)) : ""} ${data.error ? esc(data.error) : ""}</p>
      <p>Use one attachment and a subject containing <b>[PO: order number]</b> or one exact request tag. Sender matching alone cannot prove identity.</p>
      ${refs.length ? `<details><summary>Open request tags · ${refs.length}</summary>${refs.map((r) => `<p>${esc(r.partner_id)} · ${esc(r.reference)}<br><code>[Request: ${esc(r.id)}]</code></p>`).join("")}</details>` : ""}
      <form id="import-email">${field("Saved message (.eml)", '<input name="file" type="file" accept=".eml,message/rfc822" required>')}<button type="submit" class="button button-primary">Import email</button></form>
      <details><summary>Connection setup</summary><p>Set IMAP, SMTP and ClearTax credentials on the server and restart the dashboard. See docs/PARTNER_SERVICES.md. Passwords and API tokens stay on the server.</p></details>
    </section>`;
    const logs = `<section class="panel ws-card service-panel"><header><h3>Mail activity</h3>${button("Refresh", 'id="refresh-services"')}</header>
      <p>Held emails remain in the original mailbox. Fix the route or subject and reimport the .eml file.</p>
      <div class="service-log">${
        data.received
          .map(
            (
              m,
            ) => `<article><header>${badge(m.document_id ? "imported" : "held")}<small>${esc(date(m.created))}</small></header>
      <p>${esc(m.sender || "Unknown sender")} · ${esc(m.channel)}</p>${m.document_id ? button("Open document", `data-mail-doc="${esc(m.document_id)}"`) : esc(m.reason)}</article>`,
          )
          .join("") || "<p>No messages received yet.</p>"
      }</div>
      <h3>Decision emails</h3>
      <p>${esc(data.delivery_error || "Sent means the mail server accepted the message.")}</p>
      <div class="service-log">${
        data.outgoing
          .map(
            (
              m,
            ) => `<article><header>${badge(m.state)}<small>${esc(date(m.updated))}</small></header>
      <p>${esc(m.reference)} · ${esc(m.decision)} · ${esc(m.recipient)}</p><small>Attempts · ${m.attempts} ${esc(m.error)}</small>
      ${["failed", "uncertain"].includes(m.state) ? button("Retry", `data-mail-retry="${esc(m.id)}" data-state="${esc(m.state)}"`) : ""}</article>`,
          )
          .join("") || "<p>No decisions queued yet.</p>"
      }</div>
    </section>`;
    const panel = dialog(
      "Email & GST",
      `<div class="service-grid">${controls}<div>${inbox}${logs}</div></div>`,
      true,
    );
    const form = panel.querySelector("#partner-service-form");
    let version = 0;
    function edit(p) {
      version = p?.version || 0;
      form.reset();
      form.elements.partner_id.readOnly = !!p;
      form.elements.partner_id.value = p?.partner_id || "";
      form.elements.email.value = p?.email || "";
      form.elements.gstin.value = p?.gstin || "";
      form.elements.receive_email.checked = !!p?.receive_email;
      form.elements.send_decisions.checked = !!p?.send_decisions;
      form.querySelector("button").textContent = p
        ? "Update settings"
        : "Save settings";
      (p ? form.elements.email : form.elements.partner_id).focus();
    }
    async function action(target, fn) {
      target.disabled = true;
      panel.querySelector(".business-form-error")?.remove();
      try {
        const documentId = await fn();
        panel.close();
        await refresh();
        if (documentId) await openDocument(documentId);
        else await open();
      } catch (err) {
        errorIn(panel, err);
        panel
          .querySelector(".business-form-error")
          ?.scrollIntoView({ block: "nearest" });
      } finally {
        target.disabled = false;
      }
    }
    form.onsubmit = (e) => {
      e.preventDefault();
      void action(form.querySelector("button"), async () => {
        const f = form.elements;
        await request(
          base,
          json({
            partner_id: f.partner_id.value,
            email: f.email.value,
            receive_email: f.receive_email.checked,
            send_decisions: f.send_decisions.checked,
            gstin: f.gstin.value,
            version,
          }),
        );
        toast("Supplier settings saved.");
      });
    };
    panel.querySelector("#import-email").onsubmit = (e) => {
      e.preventDefault();
      const file = e.target.elements.file.files[0];
      void action(e.target.querySelector("button"), async () => {
        const r = await request(base + "/import", {
          method: "POST",
          headers: { "Content-Type": "message/rfc822" },
          body: file,
        });
        if (r.state === "held") toast("Held · " + r.reason);
        if (r.state === "duplicate")
          toast("Already imported. Opening the original.");
        return r.document_id;
      });
    };
    panel.addEventListener("click", (e) => {
      const b = e.target.closest("button");
      if (!b) return;
      if (b.id === "new-service") edit(null);
      if (b.dataset.serviceEdit !== undefined)
        edit(data.partners[b.dataset.serviceEdit]);
      if (b.id === "refresh-services") void action(b, async () => {});
      if (b.dataset.mailDoc) void action(b, async () => b.dataset.mailDoc);
      if (b.id === "check-mailbox")
        void action(b, async () => {
          const r = await request(base + "/check", json({}));
          toast("Imported " + r.imported + " documents.");
        });
      if (b.dataset.gstCheck !== undefined)
        void action(b, async () => {
          const p = data.partners[b.dataset.gstCheck];
          const r = await request(
            base + "/gst",
            json({ partner_id: p.partner_id }),
          );
          toast("GST registration · " + r.state);
        });
      if (b.dataset.mailRetry) {
        const uncertain = b.dataset.state === "uncertain";
        if (
          uncertain &&
          !confirm(
            "The last delivery may have succeeded. Send again and risk a duplicate?",
          )
        )
          return;
        void action(b, async () => {
          await request(
            base + "/mail/" + b.dataset.mailRetry + "/retry",
            json({ accept_duplicate: uncertain }),
          );
        });
      }
    });
  }
  return { open, gst, summary };
}
