export function invoiceExchange({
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
}) {
  const base = "/invoice-exchange";
  const settings = {
    edifact: [
      "Buyer identifier",
      "",
      "Download a single UN/EDIFACT D.96A INVOIC message.",
    ],
    sap: [
      "Supplier CardCode",
      "Tax code (optional)",
      "Create a purchase invoice in SAP Business One. SKUs must match SAP item codes.",
    ],
    tally: [
      "Supplier ledger",
      "Purchase ledger",
      "Create an accounting purchase voucher with two balanced ledger entries.",
    ],
    zoho: [
      "Vendor ID",
      "Expense account ID",
      "Create a vendor bill in Zoho Books using the selected expense account.",
    ],
  };
  async function open(selected = "", provider = "edifact") {
    const { invoices, destinations } = await request(base);
    const choices = Object.entries(destinations)
      .map(
        ([id, d]) =>
          `<button type="button" class="erp-destination" data-erp="${id}" aria-pressed="${provider === id}"><strong>${esc(d.name)}</strong><small>${id === "edifact" ? "EDI file" : d.ready ? "Connection configured" : "Preview only"} · ${esc(d.format.toUpperCase())}</small></button>`,
      )
      .join("");
    const panel = dialog(
      "Invoice exchange",
      `<div class="erp-picker">${choices}</div><p id="erp-description"></p>
     ${
       invoices.length
         ? `<div class="erp-work"><section>
     ${field("Approved invoice", `<select id="erp-invoice">${invoices.map((i) => `<option value="${esc(i.id)}" ${selected === i.id ? "selected" : ""}>${esc(i.fields.invoice_number)} · ${esc(i.partner_id)} · ${esc(i.fields.po_number)}</option>`).join("")}</select>`)}
     <div id="erp-mapping"></div>
     </section><section class="ws-card panel erp-preview" id="erp-preview" aria-live="polite"></section></div>
     <section id="erp-history"></section>`
         : `<div class="business-empty"><h3>No approved invoices yet</h3><p>Upload a supplier invoice, record the goods receipt and approve it to preview or export. EDI files use the same upload form as PDFs.</p></div>`
     }
     <details class="erp-help"><summary>Setup and supported formats</summary><p>Use .edi or .edifact for a single INVOIC message. See examples/payables/rivermill.edi for the supported fields. Configure ERP destinations on the server using .env.partner-services.example. Check the company, tax settings, currency and supplier mapping before posting. A download does not create an ERP receipt.</p></details>`,
      true,
    );
    const $ = (selector) => panel.querySelector(selector);
    let revision = 0;
    function reset() {
      revision++;
      $(".business-form-error")?.remove();
      if ($("#erp-preview"))
        $("#erp-preview").innerHTML =
          "<h3>Payload preview</h3><p>Enter the destination details and preview the approved invoice here.</p>";
    }
    function render() {
      reset();
      const [party, account, description] = settings[provider];
      const dest = destinations[provider];
      panel
        .querySelectorAll("[data-erp]")
        .forEach((b) =>
          b.setAttribute("aria-pressed", String(b.dataset.erp === provider)),
        );
      $("#erp-description").textContent = description;
      if (!invoices.length) return;
      const invoice = invoices.find((i) => i.id === $("#erp-invoice").value);
      const data = invoice.fields;
      const active = invoice.attempts.find((a) =>
        ["sent", "sending", "uncertain"].includes(a.state),
      );
      $("#erp-mapping").innerHTML =
        `<p><strong>${esc(data.currency)} ${esc(data.total)}</strong> · ${data.items.length} lines</p>
        <form id="erp-form">${field(party, '<input name="party" required maxlength="100" autocomplete="off">')}
        ${account ? field(account, `<input name="account" maxlength="100" ${provider === "sap" ? "" : "required"}>`) : ""}
        ${data.date ? `<p>Invoice date · ${esc(data.date)}</p>` : field("Invoice date from original", '<input name="invoice_date" type="date" required>')}
        ${dest.ready ? `<p>${esc(dest.company)} · ${esc(dest.currency)}<br>${esc(dest.url)}</p>` : ""}
        ${provider !== "edifact" && active ? `<p>ERP posting · ${badge(active.state)}. See delivery history below.</p>` : ""}
        <button class="button button-primary" type="submit">Preview ${esc(dest.format.toUpperCase())}</button></form>`;
      $("#erp-history").innerHTML = `<h3>ERP delivery history</h3>${
        invoice.attempts
          .map((a) => {
            const resolve =
              a.state === "uncertain" ||
              (a.state === "sending" && Date.now() / 1000 - a.created > 300);
            return `<article class="ws-card panel"><header><strong>${esc(destinations[a.provider].name)}</strong>${badge(a.state)}<small>${esc(date(a.updated))}</small></header>${esc(a.detail)}
        ${resolve ? `<form class="erp-reconcile" data-attempt="${esc(a.id)}"><p>Check the destination before making another attempt.</p>${field("Observed outcome", '<select name="posted" required><option value="">Choose an outcome</option><option value="yes">Posting found</option><option value="no">Confirmed absent</option></select>')}${field("External receipt or verification note", '<input required name="evidence" maxlength="300">')}<button class="button button-secondary">Record outcome</button></form>` : ""}</article>`;
          })
          .join("") || "<p>No delivery attempts for this invoice.</p>"
      }`;
      const form = $("#erp-form");
      form.oninput = reset;
      form.onsubmit = async (e) => {
        e.preventDefault();
        reset();
        const current = revision;
        const body = { provider, ...Object.fromEntries(new FormData(form)) };
        const path = base + "/" + invoice.id;
        try {
          const p = await request(path + "/preview", json(body));
          if (current !== revision || !panel.open) return;
          const format = p.destination.format;
          $("#erp-preview").innerHTML =
            `<h3>Payload preview · ${esc(format.toUpperCase())}</h3><pre></pre>
          <div class="ws-actions">${button("Download " + esc(format.toUpperCase()), 'id="erp-download"')}${p.destination.ready && !active ? button("Send to " + esc(dest.name), 'id="erp-send"', "primary") : ""}</div>`;
          $("#erp-preview pre").textContent = p.payload;
          $("#erp-download").onclick = () => {
            const a = document.createElement("a");
            a.href = URL.createObjectURL(
              new Blob([p.payload], { type: "application/octet-stream" }),
            );
            a.download = "invoice-" + invoice.id + "." + format;
            a.click();
            setTimeout(() => URL.revokeObjectURL(a.href), 1000);
          };
          const send = $("#erp-send");
          if (send)
            send.onclick = async () => {
              if (
                !confirm(
                  "Create an accounting record in " +
                    dest.name +
                    " for " +
                    data.currency +
                    " " +
                    data.total +
                    "?",
                )
              )
                return;
              send.disabled = true;
              try {
                const result = await request(
                  path + "/send",
                  json({ ...body, digest: p.digest }),
                );
                toast("ERP delivery · " + result.state);
                if (panel.open) await open(invoice.id, provider);
              } catch (err) {
                errorIn(panel, err);
              }
            };
        } catch (err) {
          if (current === revision) errorIn(panel, err);
        }
      };
    }
    panel.querySelectorAll("[data-erp]").forEach(
      (b) =>
        (b.onclick = () => {
          provider = b.dataset.erp;
          render();
        }),
    );
    if ($("#erp-invoice")) $("#erp-invoice").onchange = render;
    panel.addEventListener("submit", async (event) => {
      const form = event.target;
      if (!form.dataset.attempt) return;
      event.preventDefault();
      try {
        await request(
          base + "/" + form.dataset.attempt + "/reconcile",
          json({
            posted: form.elements.posted.value === "yes",
            evidence: form.elements.evidence.value,
          }),
        );
        await open($("#erp-invoice").value, provider);
      } catch (err) {
        errorIn(panel, err);
      }
    });
    render();
  }
  return { open };
}
