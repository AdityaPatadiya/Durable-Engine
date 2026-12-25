"""Strict single-invoice UN/EDIFACT D.96A trading partner profile."""

from __future__ import annotations

import re
from datetime import date, datetime
from decimal import Decimal
from typing import Any

EXTENSIONS = {".edi", ".edifact"}


def segments(text: str) -> list[list[list[str]]]:
    """Split on unescaped separators without losing literal service characters."""
    rows: list[list[list[str]]] = []
    row = [[""]]
    escaped = False
    text = text.strip()
    if text.startswith("UNA:+.? '"):
        text = text[9:].lstrip()
    if len(text) > 65536 or not text.isascii():
        raise ValueError("Use the ASCII INVOIC profile up to 64 KiB")
    for char in text:
        if char in "\r\n" and row == [[""]] and not escaped:
            continue
        if not char.isprintable():
            raise ValueError("Invalid EDIFACT character")
        if escaped:
            if char not in "?:+'":
                raise ValueError("Invalid EDIFACT escape")
            row[-1][-1] += char
            escaped = False
        elif char == "?":
            escaped = True
        elif char == "+":
            row.append([""])
        elif char == ":":
            row[-1].append("")
        elif char == "'":
            rows.append(row)
            row = [[""]]
        else:
            row[-1][-1] += char
        if len(row) > 10 or len(row[-1]) > 10 or len(row[-1][-1]) > 120 or len(rows) > 420:
            raise ValueError("EDIFACT segment exceeds invoice profile limits")
    if escaped or row != [[""]]:
        raise ValueError("Missing EDIFACT segment terminator")
    return rows


def parse(text: str) -> dict[str, Any]:
    rows = segments(text)
    index = 0

    def read(tag: str, *pattern: str) -> list[str]:
        nonlocal index
        if index == len(rows):
            raise ValueError("Missing " + tag + " segment")
        row = rows[index]
        index += 1
        if row[0] != [tag] or len(row) != len(pattern) + 1:
            raise ValueError(f"Expected {tag} at segment {index}")
        result = []
        for parts, template in zip(row[1:], pattern, strict=True):
            fixed = template.split(":")
            if len(parts) != len(fixed):
                raise ValueError("Unexpected component count in " + tag)
            for value, expected in zip(parts, fixed, strict=True):
                if expected == "*" and value.strip() == value and value:
                    result.append(value)
                elif value != expected or expected == "*":
                    raise ValueError("Invalid " + tag + " component")
        return result

    sender, buyer, day, clock, control = read("UNB", "UNOC:3", "*", "*", "*:*", "*")
    datetime.strptime(day + clock, "%y%m%d%H%M")
    (ref,) = read("UNH", "*", "INVOIC:D:96A:UN")
    (number,) = read("BGM", "380", "*", "9")
    (issued,) = read("DTM", "137:*:102")
    (po,) = read("RFF", "ON:*")
    (supplier,) = read("NAD", "SU", "*::ZZZ")
    (recipient,) = read("NAD", "BY", "*::ZZZ")
    if sender != supplier or buyer != recipient:
        raise ValueError("Interchange parties do not match invoice")
    (currency,) = read("CUX", "2:*:4")
    items: list[dict[str, Any]] = []
    total = Decimal(0)
    while index < len(rows) and rows[index][0] == ["LIN"]:
        (sku,) = read("LIN", str(len(items) + 1), "", "*:SA")
        (qty,) = read("QTY", "47:*")
        (price,) = read("PRI", "AAA:*")
        if not re.fullmatch(r"[1-9]\d{0,6}", qty) or not re.fullmatch(
            r"\d{1,9}(?:\.\d{1,2})?", price
        ):
            raise ValueError("Expected whole units and a price with up to two decimals")
        items.append({"sku": sku, "quantity": int(qty), "unit_price": price})
        total += int(qty) * Decimal(price)
    read("UNS", "S")
    (amount,) = read("MOA", "77:*")
    if not items or not re.fullmatch(r"\d{1,10}(?:\.\d{1,2})?", amount) or Decimal(amount) != total:
        raise ValueError("EDIFACT invoice amount must match the line totals")
    read("UNT", str(index), ref)
    read("UNZ", "1", control)
    if index != len(rows):
        raise ValueError("Expected one invoice per interchange")
    return {
        "invoice_number": number,
        "supplier_id": supplier,
        "po_number": po,
        "currency": currency,
        "date": datetime.strptime(issued, "%Y%m%d").date().isoformat(),
        "total": amount,
        "items": items,
    }


def escape(value: str) -> str:
    if not value or not value.isascii() or not value.isprintable() or value != value.strip():
        raise ValueError("Use printable ASCII identifiers for EDI")
    return re.sub(r"([?:+'])", r"?\1", value)


def render(data: dict[str, Any], buyer: str, control: str, at: datetime) -> str:
    sender = escape(data["supplier_id"])
    recipient = escape(buyer)
    issued = date.fromisoformat(data["date"]).strftime("%Y%m%d")
    rows = [
        f"UNB+UNOC:3+{sender}+{recipient}+{at:%y%m%d:%H%M}+{control}",
        "UNH+1+INVOIC:D:96A:UN",
        "BGM+380+" + escape(data["invoice_number"]) + "+9",
        f"DTM+137:{issued}:102",
        "RFF+ON:" + escape(data["po_number"]),
        f"NAD+SU+{sender}::ZZZ",
        f"NAD+BY+{recipient}::ZZZ",
        f"CUX+2:{data['currency']}:4",
    ]
    for i, item in enumerate(data["items"], 1):
        rows.extend(
            [
                f"LIN+{i}++{escape(item['sku'])}:SA",
                f"QTY+47:{item['quantity']}",
                f"PRI+AAA:{item['unit_price']}",
            ]
        )
    rows.extend(["UNS+S", f"MOA+77:{data['total']}"])
    rows.extend([f"UNT+{len(rows)}+1", f"UNZ+1+{control}"])
    text = "'\n".join(rows) + "'\n"
    parse(text)
    return text
