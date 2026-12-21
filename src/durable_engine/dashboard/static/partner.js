const $ = (selector) => document.querySelector(selector);
const esc = (value) =>
  String(value ?? "").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  );
const human = (value) => String(value).replaceAll("_", " ");
let token =
    sessionStorage.getItem("partner-token") ||
    sessionStorage.getItem("durable-token") ||
    "",
  previewPartner = "",
  identity = null,
  busy = false;
const badge = (value) =>
  `<span class="business-state business-${esc(value)}">${esc(human(value))}</span>`;
function error(value) {
  $("#partner-error").textContent = value.message || String(value);
  $("#partner-error").hidden = false;
}
async function api(path, options = {}) {
  const response = await fetch("/v1/business" + path, {
    ...options,
    headers: {
      ...(token ? { Authorization: "Bearer " + token } : {}),
      ...options.headers,
    },
  });
  const result = await response.json();
  if (!response.ok)
    throw new Error(result.error || "This request could not be completed");
  return result;
}
async function download(path, filename) {
  const response = await fetch("/v1/business/portal/" + path, {
    headers: token ? { Authorization: "Bearer " + token } : {},
  });
  if (!response.ok) throw new Error("Document download was rejected");
  const url = URL.createObjectURL(await response.blob()),
    a = document.createElement("a");
  a.href = url;
  a.download = filename;
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
function signIn() {
  $("#partner-content").innerHTML =
    '<section class="panel partner-auth"><span class="eyebrow">PARTNER ACCESS</span><h1>Your document inbox</h1><p>Use the partner token provided by the workspace administrator.</p><form id="partner-login"><label class="field-label">Partner access token<input id="partner-token" type="password" required autocomplete="off"></label><button class="button button-primary">Open inbox</button></form></section>';
  $("#partner-login").onsubmit = (event) => {
    event.preventDefault();
    token = $("#partner-token").value;
    sessionStorage.setItem("partner-token", token);
    void refresh();
  };
}
async function refresh() {
  if (busy) return;
  try {
    identity = (await api("/me")).identity;
    if (!["partner", "admin"].includes(identity.role))
      throw new Error("Use a partner account to open this portal");
    const inbox = await api(
      "/portal/inbox" +
        (previewPartner
          ? "?partner_id=" + encodeURIComponent(previewPartner)
          : ""),
    );
    const preview =
      identity.role === "admin" && inbox.partners.length
        ? `<label class="field-label">Administrator preview<select id="preview-partner">${inbox.partners.map((id) => `<option value="${esc(id)}" ${id === inbox.partner_id ? "selected" : ""}>${esc(id)}</option>`).join("")}</select></label>`
        : "";
    const example = inbox.example.po_number
      ? `<p class="footnote">Fictional order · ${esc(inbox.example.supplier_name)}</p><button class="button button-secondary" id="partner-sample">Sample invoice · ${esc(inbox.example.po_number)}</button>`
      : "";
    $("#partner-error").hidden = true;
    $("#partner-identity").textContent = inbox.partner_id;
    $("#partner-sign-out").hidden = false;
    const requests = inbox.requests.filter((r) => r.state === "open");
    $("#partner-content").innerHTML =
      `<section class="partner-intro"><span class="eyebrow">PARTNER DOCUMENT EXCHANGE</span><h1>Send the right document.<br>Follow its review.</h1><p>Your invoices are checked against the requested purchase order. The workspace team reviews the information before it continues to accounts.</p>${preview}${example}</section><div class="partner-requests">${requests.length ? requests.map((r) => `<article class="panel partner-request"><div class="card-heading">${badge("waiting_document")}<span>${esc(r.po_number)}</span></div><h2>${esc(r.title)}</h2><p>${esc(r.case_title)}</p><form data-upload-request="${esc(r.id)}" data-case-id="${esc(r.case_id)}"><label class="field-label">Invoice file<input type="file" name="file" required accept=".pdf,.txt,.csv,.json,.png,.jpg,.jpeg"></label><button class="button button-primary" type="submit">Upload for review</button></form><p class="footnote">PDF, text, JSON, CSV or image · up to 10 MiB. Scanned images use OCR when available.</p></article>`).join("") : '<section class="panel partner-request"><h2>No documents requested</h2><p>Document requests from the workspace team will appear here.</p></section>'}</div><section class="panel"><div class="panel-header"><h2>Your submitted documents</h2></div>${inbox.documents.length ? inbox.documents.map((d) => `<article class="partner-document"><div><h3>${esc(d.filename)}</h3>${badge(d.state)}<p>${esc(d.extracted.po_number || "Purchase order needs review")} · ${new Date(d.created * 1000).toLocaleString()}</p>${d.note ? `<p>Reviewer: ${esc(d.note)}</p>` : ""}${d.validation.errors?.length ? `<p>${esc(d.validation.errors.join("; "))}</p>` : ""}</div><button class="button button-secondary" data-download="${esc(d.id)}" data-filename="${esc(d.filename)}">Download original</button></article>`).join("") : '<div class="business-empty"><p>Your uploaded documents and review results will appear here.</p></div>'}</section>`;
    $("#preview-partner")?.addEventListener("change", (event) => {
      previewPartner = event.target.value;
      void refresh();
    });
    $("#partner-sample")?.addEventListener("click", () =>
      download("sample-invoice.pdf", "sample-invoice.pdf").catch(error),
    );
    document
      .querySelectorAll("[data-download]")
      .forEach(
        (button) =>
          (button.onclick = () =>
            download(
              "documents/" + button.dataset.download + "/download",
              button.dataset.filename,
            ).catch(error)),
      );
    document.querySelectorAll("[data-upload-request]").forEach(
      (form) =>
        (form.onsubmit = async (event) => {
          event.preventDefault();
          busy = true;
          const button = form.querySelector("button");
          button.disabled = true;
          button.textContent = "Extracting document…";
          try {
            const data = new FormData(form);
            data.set("request_id", form.dataset.uploadRequest);
            data.set("case_id", form.dataset.caseId);
            data.set("partner_id", inbox.partner_id);
            await api("/portal/upload", { method: "POST", body: data });
            busy = false;
            await refresh();
          } catch (exc) {
            error(exc);
          } finally {
            busy = false;
            button.disabled = false;
            button.textContent = "Upload for review";
          }
        }),
    );
  } catch (exc) {
    if (!identity || !token) signIn();
    error(exc);
  }
}
$("#partner-sign-out").onclick = () => {
  token = "";
  identity = null;
  sessionStorage.removeItem("partner-token");
  sessionStorage.removeItem("durable-token");
  $("#partner-sign-out").hidden = true;
  $("#partner-identity").textContent = "";
  signIn();
};
setInterval(() => {
  if (
    !document.hidden &&
    identity &&
    !document.querySelector("#preview-partner:focus") &&
    !document.querySelector('input[type="file"]:focus') &&
    ![...document.querySelectorAll('input[type="file"]')].some(
      (input) => input.files.length,
    )
  )
    void refresh();
}, 5000);
void refresh();
