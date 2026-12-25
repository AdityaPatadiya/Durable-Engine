"""Map approved supplier invoices to explicit, administrator-previewed ERP requests."""

from __future__ import annotations

import hashlib
import json
import os
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Literal
from urllib.parse import urlsplit
from xml.etree.ElementTree import Element, SubElement, tostring

import httpx
from lxml import etree
from pydantic import BaseModel, ConfigDict, Field

from durable_engine.business import edi

Provider = Literal["edifact", "sap", "tally", "zoho"]
NAMES = {
    "edifact": "EDIFACT INVOIC",
    "sap": "SAP Business One",
    "tally": "TallyPrime",
    "zoho": "Zoho Books",
}


class Export(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, strict=True)
    provider: Provider
    party: str = Field(min_length=1, max_length=100)
    account: str = Field(default="", max_length=100)
    invoice_date: str = Field(default="", max_length=10)


def setting(key: str) -> str:
    return os.getenv("DURABLE_" + key, "").strip()


def target(provider: str) -> dict[str, Any]:
    if provider == "edifact":
        return {"name": NAMES[provider], "ready": False, "format": "edi"}
    if provider == "zoho":
        url = setting("ZOHO_URL") or "https://www.zohoapis.in"
        required = ["ZOHO_ORG", "ZOHO_TOKEN"]
        company = setting("ZOHO_ORG")
    elif provider == "sap":
        url = setting("SAP_URL")
        required = ["SAP_COMPANY", "SAP_USER", "SAP_PASSWORD"]
        company = setting("SAP_COMPANY")
    else:
        url = setting("TALLY_URL")
        required = ["TALLY_COMPANY"]
        company = setting("TALLY_COMPANY")
    currency = setting(provider.upper() + "_CURRENCY").upper()
    try:
        parts = urlsplit(url)
        secure = parts.scheme == "https" or (provider == "tally" and parts.scheme == "http")
        valid = bool(
            parts.hostname
            and secure
            and not (parts.username or parts.password or parts.query or parts.fragment)
        )
    except ValueError:
        valid = False
    return {
        "name": NAMES[provider],
        "url": url.rstrip("/") if valid else "",
        "company": company,
        "ready": bool(valid and all(setting(k) for k in required) and len(currency) == 3),
        "currency": currency,
        "format": "xml" if provider == "tally" else "json",
    }


def tally(data: dict[str, Any], mapping: Export, company: str) -> str:
    if not mapping.account:
        raise ValueError("Provide a purchase ledger")
    root = Element("ENVELOPE")
    SubElement(SubElement(root, "HEADER"), "TALLYREQUEST").text = "Import Data"
    body = SubElement(SubElement(root, "BODY"), "IMPORTDATA")
    info = SubElement(body, "REQUESTDESC")
    SubElement(info, "REPORTNAME").text = "Vouchers"
    SubElement(SubElement(info, "STATICVARIABLES"), "SVCURRENTCOMPANY").text = company
    msg = SubElement(SubElement(body, "REQUESTDATA"), "TALLYMESSAGE")
    voucher = SubElement(
        msg, "VOUCHER", VCHTYPE="Purchase", ACTION="Create", OBJVIEW="Accounting Voucher View"
    )
    for tag, value in {
        "DATE": data["date"].replace("-", ""),
        "REFERENCE": data["invoice_number"],
        "VOUCHERTYPENAME": "Purchase",
        "PARTYLEDGERNAME": mapping.party,
        "ISINVOICE": "No",
        "PERSISTEDVIEW": "Accounting Voucher View",
        "NARRATION": "Purchase order " + data["po_number"],
    }.items():
        SubElement(voucher, tag).text = value
    for ledger, debit in [(mapping.party, False), (mapping.account, True)]:
        line = SubElement(voucher, "ALLLEDGERENTRIES.LIST")
        SubElement(line, "LEDGERNAME").text = ledger
        SubElement(line, "ISDEEMEDPOSITIVE").text = "Yes" if debit else "No"
        SubElement(line, "ISPARTYLEDGER").text = "No" if debit else "Yes"
        SubElement(line, "AMOUNT").text = ("-" if debit else "") + data["total"]
    xml = tostring(root, encoding="unicode")
    try:
        etree.fromstring(xml.encode())
    except etree.XMLSyntaxError as exc:
        raise ValueError("Invalid characters in voucher") from exc
    return xml


def render(row: Any, mapping: Export) -> dict[str, Any]:
    from durable_engine.business.documents import Invoice

    if (
        row["state"] != "approved"
        or json.loads(row["validation"]).get("profile", "invoice") != "invoice"
    ):
        raise ValueError("Only approved invoices can be exported")
    invoice = Invoice.model_validate(json.loads(row["extracted"]))
    data = invoice.model_dump(mode="json")
    try:
        issued = date.fromisoformat(invoice.date or mapping.invoice_date)
    except ValueError as exc:
        raise ValueError("Use an invoice date in YYYY-MM-DD format") from exc
    data["date"] = issued.isoformat()
    for amount in [invoice.total, *[line.unit_price for line in invoice.items]]:
        if amount != amount.quantize(Decimal("0.01")):
            raise ValueError("Export supports prices with up to two decimal places")
    data["total"] = f"{invoice.total:.2f}"
    for item, line in zip(data["items"], invoice.items, strict=True):
        item["unit_price"] = f"{line.unit_price:.2f}"
    provider = mapping.provider
    dest = target(provider)
    if dest.get("currency") and dest["currency"] != invoice.currency:
        raise ValueError("Invoice currency differs from the configured destination")
    if provider == "edifact":
        payload = edi.render(
            data, mapping.party, row["id"][:14], datetime.fromtimestamp(row["updated"], UTC)
        )
    elif provider == "tally":
        payload = tally(data, mapping, dest["company"] or "SET_COMPANY_BEFORE_IMPORT")
    elif provider == "sap":
        payload = json.dumps(
            {
                "CardCode": mapping.party,
                "NumAtCard": invoice.invoice_number,
                "DocDate": data["date"],
                "DocCurrency": invoice.currency,
                "Comments": "PO " + invoice.po_number,
                "DocumentLines": [
                    {
                        "ItemCode": line.sku,
                        "Quantity": line.quantity,
                        "UnitPrice": float(line.unit_price),
                        **({"TaxCode": mapping.account} if mapping.account else {}),
                    }
                    for line in invoice.items
                ],
            },
            indent=2,
        )
    else:
        if not mapping.party.isdigit() or not mapping.account.isdigit():
            raise ValueError("Enter numeric Zoho vendor and expense account IDs")
        payload = json.dumps(
            {
                "vendor_id": mapping.party,
                "bill_number": invoice.invoice_number,
                "date": data["date"],
                "reference_number": invoice.po_number,
                "line_items": [
                    {
                        "account_id": mapping.account,
                        "name": line.sku,
                        "quantity": line.quantity,
                        "rate": float(line.unit_price),
                    }
                    for line in invoice.items
                ],
            },
            indent=2,
        )
    # Bind confirmation to the document, exact bytes and destination, excluding credentials.
    digest = hashlib.sha256(
        json.dumps([row["id"], dest, payload], sort_keys=True).encode()
    ).hexdigest()
    return {"provider": provider, "payload": payload, "digest": digest, "destination": dest}


def receipt(provider: str, response: httpx.Response) -> tuple[str, str]:
    if 400 <= response.status_code < 500 and response.status_code != 408:
        return "rejected", f"HTTP {response.status_code}"
    if not response.is_success:
        return "uncertain", f"HTTP {response.status_code}"
    if provider == "tally":
        tree = etree.fromstring(
            response.content, etree.XMLParser(resolve_entities=False, no_network=True)
        )
        if tree.findtext(".//CREATED") == "1" and tree.findtext(".//ERRORS") == "0":
            return "sent", tree.findtext(".//LASTVCHID") or "1 voucher created"
        if tree.findtext(".//CREATED") == "0" and tree.find(".//LINEERROR") is not None:
            return "rejected", "Tally rejected the voucher"
    else:
        data = response.json()
        if provider == "sap" and data.get("DocEntry"):
            return "sent", str(data["DocEntry"])
        if provider == "zoho" and data.get("code") == 0 and data.get("bill", {}).get("bill_id"):
            return "sent", str(data["bill"]["bill_id"])
    return "uncertain", "No confirmed receipt"


async def deliver(preview: dict[str, Any]) -> tuple[str, str]:
    provider = preview["provider"]
    dest = preview["destination"]
    if not dest["ready"] or target(provider) != dest:
        return "rejected", "Destination unavailable"
    url = dest["url"]
    posting = False
    try:
        async with httpx.AsyncClient(timeout=15, trust_env=False, follow_redirects=False) as client:
            headers = {"Content-Type": "application/json"}
            params = {}
            if provider == "sap":
                login = await client.post(
                    url + "/Login",
                    json={
                        "CompanyDB": dest["company"],
                        "UserName": setting("SAP_USER"),
                        "Password": setting("SAP_PASSWORD"),
                    },
                )
                login.raise_for_status()
                if not client.cookies.get("B1SESSION"):
                    client.cookies.set("B1SESSION", login.json()["SessionId"])
                url += "/PurchaseInvoices"
            elif provider == "zoho":
                url += "/books/v3/bills"
                headers["Authorization"] = "Zoho-oauthtoken " + setting("ZOHO_TOKEN")
                params["organization_id"] = dest["company"]
            elif provider == "tally":
                headers["Content-Type"] = "text/xml; charset=utf-8"
            else:
                raise ValueError("File export only")
            posting = True
            response = await client.post(
                url, params=params, headers=headers, content=preview["payload"].encode()
            )
            return receipt(provider, response)
    except (httpx.ConnectError, httpx.ConnectTimeout):
        return "rejected", "Connection failed"
    except Exception as exc:
        return ("uncertain" if posting else "rejected"), type(exc).__name__
