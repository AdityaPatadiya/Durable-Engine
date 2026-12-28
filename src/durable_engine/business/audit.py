"""Invoice audit: find money at risk in a purchase register export.

Reads a purchase register exported from Tally or similar software (Excel .xlsx
or CSV), runs deterministic checks and returns findings with the amounts
involved. The file is processed in memory and nothing is stored.

Findings are flags for a person to confirm against the original bill and the
books. They are not conclusions.
"""

from __future__ import annotations

import csv
import html
import io
import json
import re
import statistics
import unicodedata
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from durable_engine.business.partner_services import valid_gstin
from durable_engine.business.payables import invoice_key

MAX_FILE = 10 * 1024 * 1024
SAMPLE = Path(__file__).with_name("audit-sample.csv")
SAMPLE_GSTIN = "24AAJCS4402R1Z0"  # fictional company in the sample register
MAX_ROWS = 50_000
MAX_FINDINGS = 1_000
HEADER_SCAN_ROWS = 40
SAME_AMOUNT_DAYS = 10
OUTLIER_FACTOR = 3.0
OUTLIER_MINIMUM = 50_000.0
OUTLIER_HISTORY = 5

FIELDS = (
    "date",
    "supplier",
    "voucher_type",
    "voucher_no",
    "invoice_no",
    "invoice_date",
    "gstin",
    "taxable",
    "cgst",
    "sgst",
    "igst",
    "cess",
    "total",
)
LABELS = {
    "date": "Voucher date",
    "supplier": "Supplier",
    "voucher_type": "Voucher type",
    "voucher_no": "Voucher number",
    "invoice_no": "Supplier invoice number",
    "invoice_date": "Supplier invoice date",
    "gstin": "Supplier GSTIN",
    "taxable": "Taxable value",
    "cgst": "CGST",
    "sgst": "SGST",
    "igst": "IGST",
    "cess": "Cess",
    "total": "Invoice total",
}
# Exact header names, most specific first. Headers are compared after normalization.
SYNONYMS: dict[str, tuple[str, ...]] = {
    "invoice_date": (
        "supplier invoice date",
        "supplier inv date",
        "supplier bill date",
        "bill date",
        "invoice date",
        "inv date",
        "reference date",
        "ref date",
    ),
    "invoice_no": (
        "supplier invoice no",
        "supplier invoice number",
        "supplier inv no",
        "supplier bill no",
        "bill no",
        "bill number",
        "invoice no",
        "invoice number",
        "inv no",
        "reference no",
        "reference number",
        "ref no",
    ),
    "voucher_no": ("vch no", "voucher no", "voucher number", "vch number", "voucher"),
    "voucher_type": ("vch type", "voucher type"),
    "date": ("date", "voucher date", "vch date", "posting date", "entry date"),
    "gstin": (
        "gstin uin",
        "gstin",
        "party gstin",
        "supplier gstin",
        "gstin of supplier",
        "gst no",
        "gst number",
        "gstin no",
    ),
    "supplier": (
        "particulars",
        "party name",
        "party s name",
        "party",
        "supplier name",
        "supplier",
        "vendor name",
        "vendor",
        "name of supplier",
        "ledger name",
        "account",
    ),
    "taxable": ("taxable value", "taxable amount", "assessable value", "taxable"),
    "total": (
        "gross total",
        "invoice value",
        "invoice amount",
        "invoice total",
        "total amount",
        "bill amount",
        "net amount",
        "total",
        "amount",
        "value",
    ),
}
TAX_WORDS = {
    "cgst": ("cgst", "central tax"),
    "sgst": ("sgst", "utgst", "state tax", "ut tax"),
    "igst": ("igst", "integrated tax"),
    "cess": ("cess",),
}
SKIP_NAMES = {"grand total", "total", "opening balance", "closing balance", "carried over"}
DATE_FORMATS = (
    "%d-%b-%y",
    "%d-%b-%Y",
    "%d-%m-%Y",
    "%d/%m/%Y",
    "%d.%m.%Y",
    "%Y-%m-%d",
    "%d-%m-%y",
    "%d/%m/%y",
    "%d %b %Y",
    "%d %B %Y",
    "%d-%B-%Y",
)
STATE_CODES = {f"{n:02d}" for n in range(1, 39)} | {"97", "99"}


class AuditError(ValueError):
    """The file cannot be audited; the message tells the user what to change."""


@dataclass
class Entry:
    line: int
    supplier: str
    total: float
    booked: date | None = None
    voucher_type: str = ""
    voucher_no: str = ""
    invoice_no: str = ""
    invoice_date: date | None = None
    gstin: str = ""
    taxable: float | None = None
    cgst: float = 0.0
    sgst: float = 0.0
    igst: float = 0.0
    cess: float = 0.0
    key: str = ""

    @property
    def tax(self) -> float:
        return self.cgst + self.sgst + self.igst + self.cess

    @property
    def when(self) -> date | None:
        return self.invoice_date or self.booked

    def public(self) -> dict[str, Any]:
        return {
            "row": self.line,
            "date": self.when.isoformat() if self.when else "",
            "voucher_no": self.voucher_no,
            "invoice_no": self.invoice_no,
            "gstin": self.gstin,
            "total": round(self.total, 2),
            "tax": round(self.tax, 2),
        }


@dataclass
class Finding:
    rule: str
    level: str  # high = likely money at risk, medium = worth checking, low = information
    title: str
    supplier: str
    detail: str
    action: str
    entries: list[Entry]
    # Rows whose gross total or tax is the money involved in this finding.
    gross_rows: list[Entry] = field(default_factory=list)
    tax_rows: list[Entry] = field(default_factory=list)

    @property
    def amount(self) -> float:
        return sum(e.total for e in self.gross_rows) + sum(e.tax for e in self.tax_rows)

    def public(self) -> dict[str, Any]:
        return {
            "rule": self.rule,
            "level": self.level,
            "title": self.title,
            "supplier": self.supplier,
            "detail": self.detail,
            "action": self.action,
            "amount": round(self.amount, 2),
            "rows": [e.line for e in self.entries],
            "entries": [e.public() for e in self.entries],
        }


# ---------------------------------------------------------------- reading


def normalize_header(value: Any) -> str:
    text = unicodedata.normalize("NFKC", str(value or "")).casefold()
    return " ".join(re.sub(r"[^a-z0-9]+", " ", text).split())


def read_table(content: bytes, filename: str) -> list[list[Any]]:
    name = filename.lower()
    if name.endswith((".xlsx", ".xlsm")):
        return _read_xlsx(content)
    if name.endswith(".xls"):
        raise AuditError(
            "Open the .xls file in Excel, save it as .xlsx or CSV, and upload it again"
        )
    if name.endswith((".csv", ".txt", ".tsv")):
        return _read_csv(content)
    raise AuditError("Upload the purchase register as an Excel .xlsx file or a CSV file")


def _read_xlsx(content: bytes) -> list[list[Any]]:
    try:
        from openpyxl import load_workbook  # type: ignore[import-untyped]
    except ImportError as error:  # pragma: no cover - dependency is declared
        raise AuditError("Excel support is not installed; upload a CSV file") from error
    try:
        book = load_workbook(io.BytesIO(content), read_only=True, data_only=True)
    except Exception as error:
        raise AuditError(
            "This Excel file could not be read. Save it again as .xlsx or CSV"
        ) from error
    try:
        # Use the sheet with the most rows; registers usually have one.
        best: list[list[Any]] = []
        for sheet in book.worksheets:
            rows = []
            for row in sheet.iter_rows(values_only=True):
                rows.append(list(row))
                if len(rows) > MAX_ROWS + HEADER_SCAN_ROWS:
                    raise AuditError(f"Audit at most {MAX_ROWS:,} rows at a time")
            if len(rows) > len(best):
                best = rows
        return best
    finally:
        book.close()


def _read_csv(content: bytes) -> list[list[Any]]:
    for encoding in ("utf-8-sig", "cp1252"):
        try:
            text = content.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    else:  # pragma: no cover - cp1252 decodes nearly anything
        raise AuditError("The CSV file is not UTF-8 or Windows text")
    sample = text[:20_000]
    try:
        dialect: Any = csv.Sniffer().sniff(sample, delimiters=",;\t|")
    except csv.Error:
        dialect = csv.excel
    rows = []
    for row in csv.reader(io.StringIO(text), dialect):
        rows.append(row)
        if len(rows) > MAX_ROWS + HEADER_SCAN_ROWS:
            raise AuditError(f"Audit at most {MAX_ROWS:,} rows at a time")
    return rows


def _match_columns(headers: list[str]) -> dict[str, list[int]]:
    """Map each field to column indexes. Tax and purchase columns may repeat per rate."""
    mapping: dict[str, list[int]] = {}
    used: set[int] = set()
    for name, synonyms in SYNONYMS.items():
        best: tuple[int, int] | None = None
        for index, header in enumerate(headers):
            if index in used or header not in synonyms:
                continue
            rank = synonyms.index(header)
            if best is None or rank < best[0]:
                best = (rank, index)
        if best is not None:
            mapping[name] = [best[1]]
            used.add(best[1])
    for name, words in TAX_WORDS.items():
        columns = [
            i
            for i, header in enumerate(headers)
            if i not in used and any(re.search(rf"\b{w}\b", header) for w in words)
        ]
        # "Input CGST" style ledgers are taxes; "CGST %" or rate-only columns are not amounts.
        columns = [
            i for i in columns if not re.fullmatch(r".*\b(rate|percent|per)\b.*", headers[i])
        ]
        if columns:
            mapping[name] = columns
            used.update(columns)
    if "taxable" not in mapping:
        purchases = [
            i
            for i, h in enumerate(headers)
            if i not in used and h.startswith(("purchase", "purchases"))
        ]
        if purchases:
            mapping["taxable"] = purchases
            used.update(purchases)
    return mapping


def detect(rows: list[list[Any]]) -> tuple[int, int, list[str], dict[str, list[int]]]:
    """Find the header (one row, or two rows joined) and the column mapping.

    Returns (first data row index, header height, header labels, mapping).
    """
    best: tuple[int, int, int, list[str], dict[str, list[int]]] | None = None
    for start in range(min(HEADER_SCAN_ROWS, len(rows))):
        for height in (1, 2):
            if start + height > len(rows):
                continue
            width = max(len(rows[start + k]) for k in range(height))
            labels = []
            for column in range(width):
                parts = [
                    str(rows[start + k][column])
                    for k in range(height)
                    if column < len(rows[start + k]) and rows[start + k][column] not in (None, "")
                ]
                labels.append(" ".join(parts))
            headers = [normalize_header(label) for label in labels]
            mapping = _match_columns(headers)
            score = (
                len(mapping)
                + (3 if "supplier" in mapping else 0)
                + (3 if "total" in mapping else 0)
            )
            if best is None or score > best[0]:
                best = (score, start, height, labels, mapping)
    if best is None or "supplier" not in best[4] or "total" not in best[4]:
        raise AuditError(
            "Could not find the supplier and invoice total columns. "
            "Check that the file has a header row, or choose the columns yourself"
        )
    _, start, height, labels, mapping = best
    return start + height, height, labels, mapping


def parse_amount(value: Any) -> float | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = unicodedata.normalize("NFKC", str(value)).strip()
    negative = text.startswith("(") and text.endswith(")") or text.startswith("-")
    credit = bool(re.search(r"\bcr\.?$", text, re.I))
    text = re.sub(r"(?i)\b(rs|inr|dr|cr)\b\.?|₹|,|\s|\(|\)|-", "", text)
    if not re.fullmatch(r"\d+(\.\d+)?", text):
        return None
    number = float(text)
    return -number if negative or credit else number


def parse_date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, (int, float)) and 20_000 < value < 80_000:
        return date(1899, 12, 30) + timedelta(days=int(value))  # Excel serial date
    text = " ".join(str(value).strip().split())
    text = text.split(" ")[0] if re.match(r"\d{4}-\d{2}-\d{2} \d", text) else text
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def _text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return " ".join(unicodedata.normalize("NFKC", str(value)).split())


def entries(
    rows: list[list[Any]], first: int, mapping: dict[str, list[int]]
) -> tuple[list[Entry], int]:
    found: list[Entry] = []
    skipped = 0
    for offset, row in enumerate(rows[first:]):
        line = first + offset + 1

        def cells(name: str, row: list[Any] = row) -> list[Any]:
            return [row[i] if i < len(row) else None for i in mapping.get(name, [])]

        def one(name: str) -> Any:
            values = cells(name)
            return values[0] if values else None

        def summed(name: str) -> float | None:
            numbers = [n for v in cells(name) if (n := parse_amount(v)) is not None]
            return sum(numbers) if numbers else None

        supplier = _text(one("supplier"))
        total = parse_amount(one("total"))
        if not supplier and total is None and not any(v not in (None, "") for v in row):
            continue  # blank line
        if not supplier or normalize_header(supplier) in SKIP_NAMES or total is None or total <= 0:
            skipped += 1
            continue
        entry = Entry(
            line=line,
            supplier=supplier,
            total=total,
            booked=parse_date(one("date")),
            voucher_type=_text(one("voucher_type")),
            voucher_no=_text(one("voucher_no")),
            invoice_no=_text(one("invoice_no")),
            invoice_date=parse_date(one("invoice_date")),
            gstin=re.sub(r"\s", "", _text(one("gstin"))).upper(),
            taxable=summed("taxable"),
            cgst=abs(summed("cgst") or 0.0),
            sgst=abs(summed("sgst") or 0.0),
            igst=abs(summed("igst") or 0.0),
            cess=abs(summed("cess") or 0.0),
        )
        found.append(entry)
    return found, skipped


# ---------------------------------------------------------------- checks


def name_key(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", unicodedata.normalize("NFKC", value).casefold())


def loose_invoice(value: str) -> str:
    """Invoice number ignoring punctuation, case and leading zeros in each number."""
    text = re.sub(r"[^A-Z0-9]", "", unicodedata.normalize("NFKC", value).upper())
    return re.sub(r"\d+", lambda m: str(int(m.group())), text)


def gstin_ok(value: str) -> bool:
    return valid_gstin(value) and value[:2] in STATE_CODES


def inr(value: float) -> str:
    """Indian digit grouping, e.g. 1,23,45,678."""
    negative = value < 0
    whole = f"{abs(value):.0f}"
    head, tail = whole[:-3], whole[-3:]
    groups: list[str] = []
    while len(head) > 2:
        groups.insert(0, head[-2:])
        head = head[:-2]
    if head:
        groups.insert(0, head)
    text = ",".join(groups + [tail]) if groups else tail
    return ("-₹" if negative else "₹") + text


def _entries(n: int) -> str:
    return f"{n} entry" if n == 1 else f"{n} entries"


def _rows(items: list[Entry]) -> str:
    lines = [str(e.line) for e in items]
    return (
        "rows " + ", ".join(lines[:-1]) + " and " + lines[-1]
        if len(lines) > 1
        else "row " + lines[0]
    )


def check(items: list[Entry], company_gstin: str, has: set[str]) -> tuple[list[Finding], list[str]]:
    findings: list[Finding] = []
    notes: list[str] = []

    # Give every row of a supplier name the GSTIN recorded on any of its rows.
    gstin_by_name: dict[str, str] = {}
    for e in items:
        if gstin_ok(e.gstin):
            gstin_by_name.setdefault(name_key(e.supplier), e.gstin)
    for e in items:
        e.key = gstin_by_name.get(name_key(e.supplier)) or "name:" + name_key(e.supplier)
    by_supplier: dict[str, list[Entry]] = defaultdict(list)
    for e in items:
        by_supplier[e.key].append(e)

    flagged_pairs: set[tuple[int, int]] = set()

    # 1. The same invoice number entered more than once for one supplier.
    if "invoice_no" in has:
        missing = [e for e in items if not e.invoice_no]
        for group in by_supplier.values():
            exact: dict[str, list[Entry]] = defaultdict(list)
            for e in group:
                if e.invoice_no:
                    exact[invoice_key(e.invoice_no)].append(e)
            for same in exact.values():
                if len(same) < 2:
                    continue
                same.sort(key=lambda e: e.line)
                for a in same:
                    for b in same:
                        if a.line < b.line:
                            flagged_pairs.add((a.line, b.line))
                amounts = {round(e.total, 2) for e in same}
                differ = (
                    ""
                    if len(amounts) == 1
                    else " The amounts differ, so one entry may be a revised bill."
                )
                findings.append(
                    Finding(
                        "duplicate_invoice",
                        "high",
                        "Same invoice entered more than once",
                        same[0].supplier,
                        f"Invoice {same[0].invoice_no} appears {len(same)} times "
                        f"({_rows(same)}).{differ}",
                        "Check the original bill. If these entries are one bill, "
                        "cancel the extra vouchers before payment.",
                        same,
                        gross_rows=same[1:],
                    )
                )
            loose: dict[str, list[Entry]] = defaultdict(list)
            for e in group:
                if e.invoice_no and loose_invoice(e.invoice_no):
                    loose[loose_invoice(e.invoice_no)].append(e)
            for similar in loose.values():
                keys = {invoice_key(e.invoice_no) for e in similar}
                if len(keys) < 2:
                    continue
                similar.sort(key=lambda e: e.line)
                # Report only entries not already paired by the exact check.
                fresh = [
                    b
                    for b in similar[1:]
                    if not any(
                        (a.line, b.line) in flagged_pairs for a in similar if a.line < b.line
                    )
                ]
                if not fresh:
                    continue
                for a in similar:
                    for b in similar:
                        if a.line < b.line:
                            flagged_pairs.add((a.line, b.line))
                numbers = ", ".join(sorted({e.invoice_no for e in similar}))
                findings.append(
                    Finding(
                        "similar_invoice_number",
                        "high",
                        "Invoice numbers that differ only in punctuation or zeros",
                        similar[0].supplier,
                        f"{numbers} ({_rows(similar)}) look like one invoice typed differently.",
                        "Compare with the supplier's bill. "
                        "Cancel any entry that repeats the same bill.",
                        similar,
                        gross_rows=fresh,
                    )
                )
        if missing:
            share = len(missing) / len(items)
            findings.append(
                Finding(
                    "missing_invoice_number",
                    "low",
                    "Entries without a supplier invoice number",
                    "Several suppliers"
                    if len({e.key for e in missing}) > 1
                    else missing[0].supplier,
                    f"{len(missing)} of {len(items)} entries ({share:.0%}) have no supplier "
                    "invoice number, so repeated bills can only be spotted by amount and date.",
                    "Record the supplier's bill number on every purchase voucher.",
                    missing[:200],
                )
            )
    else:
        notes.append(
            "No supplier invoice number column was found. "
            "Repeated bills are found by amount and date only."
        )

    # 2. Same supplier, same amount, close dates, not already explained by invoice numbers.
    for group in by_supplier.values():
        by_amount: dict[float, list[Entry]] = defaultdict(list)
        for e in group:
            by_amount[round(e.total, 2)].append(e)
        for same in by_amount.values():
            if len(same) < 2:
                continue
            # Chain dated entries whose neighbours fall within the window.
            # Undated entries cannot be compared.
            dated = [(e.when, e) for e in same if e.when]
            dated.sort(key=lambda pair: (pair[0], pair[1].line))
            clusters: list[list[Entry]] = []
            last: date | None = None
            for when, e in dated:
                if clusters and last and (when - last).days <= SAME_AMOUNT_DAYS:
                    clusters[-1].append(e)
                else:
                    clusters.append([e])
                last = when
            for cluster in clusters:
                if len(cluster) < 2:
                    continue
                pairs = {
                    (min(a.line, b.line), max(a.line, b.line))
                    for a in cluster
                    for b in cluster
                    if a.line != b.line
                }
                if pairs <= flagged_pairs:
                    continue
                if (
                    "invoice_no" in has
                    and all(e.invoice_no for e in cluster)
                    and len({invoice_key(e.invoice_no) for e in cluster}) == len(cluster)
                ):
                    level, action = (
                        "medium",
                        "Different invoice numbers, so these may be separate purchases. "
                        "Confirm against goods received.",
                    )
                else:
                    level, action = (
                        "high",
                        "Check whether these entries are the same bill. "
                        "Cancel the extra voucher before payment.",
                    )
                ordered = sorted(cluster, key=lambda e: e.line)
                findings.append(
                    Finding(
                        "same_amount_close_dates",
                        level,
                        f"Same amount within {SAME_AMOUNT_DAYS} days",
                        cluster[0].supplier,
                        f"{len(cluster)} entries of {inr(cluster[0].total)} ({_rows(ordered)}) "
                        f"within {SAME_AMOUNT_DAYS} days.",
                        action,
                        ordered,
                        gross_rows=ordered[1:],
                    )
                )
                flagged_pairs.update(pairs)

    # 3. One GSTIN recorded under several supplier names.
    names_by_gstin: dict[str, dict[str, Entry]] = defaultdict(dict)
    for e in items:
        if gstin_ok(e.gstin):
            names_by_gstin[e.gstin].setdefault(name_key(e.supplier), e)
    for gstin, names in names_by_gstin.items():
        if len(names) > 1:
            shown = sorted({e.supplier for e in names.values()})
            findings.append(
                Finding(
                    "one_gstin_many_names",
                    "medium",
                    "One supplier under several names",
                    shown[0],
                    f"GSTIN {gstin} is recorded as: {'; '.join(shown)}.",
                    "Merge these into one supplier ledger so repeated bills "
                    "and totals are visible together.",
                    list(names.values()),
                )
            )

    # 4. GSTIN validity, and tax charged without a GSTIN.
    if "gstin" in has:
        bad: dict[str, list[Entry]] = defaultdict(list)
        untaxed_missing: dict[str, list[Entry]] = defaultdict(list)
        for e in items:
            if e.gstin and not gstin_ok(e.gstin):
                bad[e.gstin + "|" + e.key].append(e)
            elif not e.gstin and e.tax > 0:
                untaxed_missing[e.key].append(e)
        for group in bad.values():
            tax = sum(e.tax for e in group)
            money = f" GST of {inr(tax)} may not be claimable." if tax else ""
            findings.append(
                Finding(
                    "invalid_gstin",
                    "high" if tax else "medium",
                    "Invalid supplier GSTIN",
                    group[0].supplier,
                    f"{group[0].gstin} is not a valid GSTIN ({_rows(group)}).{money}",
                    "Get the correct GSTIN from the supplier's registration "
                    "and correct the ledger and bill.",
                    group,
                    tax_rows=group,
                )
            )
        for group in untaxed_missing.values():
            tax = sum(e.tax for e in group)
            findings.append(
                Finding(
                    "missing_gstin",
                    "medium",
                    "GST charged but no supplier GSTIN",
                    group[0].supplier,
                    f"{_entries(len(group))} charged GST of {inr(tax)} "
                    "without a supplier GSTIN "
                    f"({_rows(group)}).",
                    "Record the supplier's GSTIN. Input tax credit needs a registered supplier.",
                    group,
                    tax_rows=group,
                )
            )
    else:
        notes.append("No supplier GSTIN column was found. GSTIN checks were skipped.")

    # 5. Tax type against supplier and buyer states, and CGST equal to SGST.
    taxes = {"cgst", "sgst", "igst"} & has
    if company_gstin and taxes:
        home = company_gstin[:2]
        wrong: dict[str, list[Entry]] = defaultdict(list)
        for e in items:
            if not gstin_ok(e.gstin):
                continue
            local = e.gstin[:2] == home
            if local and e.igst > 0.5:
                wrong["IGST charged on a purchase within your state|" + e.key].append(e)
            elif not local and e.cgst + e.sgst > 0.5:
                wrong["CGST and SGST charged on a purchase from another state|" + e.key].append(e)
        for reason_key, group in wrong.items():
            reason = reason_key.split("|")[0]
            findings.append(
                Finding(
                    "wrong_tax_type",
                    "medium",
                    "Tax type does not match the supplier's state",
                    group[0].supplier,
                    f"{reason} ({_rows(group)}); GST {inr(sum(e.tax for e in group))}.",
                    "Unless the place of supply differs (for example some services or "
                    "SEZ supplies), ask the supplier to correct the bill before claiming "
                    "the credit.",
                    group,
                    tax_rows=group,
                )
            )
    elif taxes:
        notes.append("Add your company GSTIN to check IGST against CGST and SGST by state.")
    if {"cgst", "sgst"} <= has:
        uneven = [e for e in items if (e.cgst or e.sgst) and abs(e.cgst - e.sgst) > 1.0]
        if uneven:
            findings.append(
                Finding(
                    "cgst_sgst_mismatch",
                    "medium",
                    "CGST and SGST are not equal",
                    "Several suppliers" if len({e.key for e in uneven}) > 1 else uneven[0].supplier,
                    f"{_entries(len(uneven))} with different CGST "
                    "and SGST amounts "
                    f"({_rows(uneven[:20])}{' and more' if len(uneven) > 20 else ''}).",
                    "CGST and SGST should be equal. Check the bill and correct the entry.",
                    uneven[:200],
                    tax_rows=uneven,
                )
            )
    elif not taxes:
        notes.append("No CGST, SGST or IGST columns were found. Tax checks were skipped.")

    # 6. Unusually large bills for a supplier.
    for group in by_supplier.values():
        if len(group) < OUTLIER_HISTORY:
            continue
        median = statistics.median(e.total for e in group)
        large = [e for e in group if e.total >= max(OUTLIER_MINIMUM, OUTLIER_FACTOR * median)]
        if large and len(large) <= len(group) // 4:
            findings.append(
                Finding(
                    "unusual_amount",
                    "low",
                    "Unusually large bill for this supplier",
                    group[0].supplier,
                    f"{_rows(large).capitalize()}: {', '.join(inr(e.total) for e in large)}; "
                    f"this supplier's typical bill is {inr(median)}.",
                    "Confirm the quantity and rate against the purchase order and goods received.",
                    large,
                )
            )

    order = {"high": 0, "medium": 1, "low": 2}
    findings.sort(key=lambda f: (order[f.level], -f.amount, f.supplier))
    return findings, notes


def money(findings: list[Finding]) -> tuple[float, float]:
    """Likely-at-risk and worth-checking totals, counting each row's money once."""
    gross: dict[str, set[int]] = {"high": set(), "medium": set()}
    tax: dict[str, set[int]] = {"high": set(), "medium": set()}
    lookup: dict[int, Entry] = {}
    for f in findings:
        if f.level not in gross:
            continue
        for e in f.gross_rows:
            gross[f.level].add(e.line)
            lookup[e.line] = e
        for e in f.tax_rows:
            tax[f.level].add(e.line)
            lookup[e.line] = e
    likely_rows = gross["high"]
    likely = sum(lookup[n].total for n in likely_rows) + sum(
        lookup[n].tax for n in tax["high"] - likely_rows
    )
    counted = likely_rows | gross["medium"]
    check_gross = gross["medium"] - likely_rows
    worth = sum(lookup[n].total for n in check_gross) + sum(
        lookup[n].tax for n in tax["medium"] - counted - tax["high"]
    )
    return round(likely, 2), round(worth, 2)


# ---------------------------------------------------------------- entry point


def run(
    content: bytes,
    filename: str,
    *,
    company_gstin: str = "",
    company_name: str = "",
    mapping: dict[str, int | list[int]] | None = None,
) -> dict[str, Any]:
    if not content:
        raise AuditError("The file is empty")
    company_gstin = re.sub(r"\s", "", company_gstin).upper()
    if company_gstin and not gstin_ok(company_gstin):
        raise AuditError("Your company GSTIN is not valid. Correct it or leave it blank")
    rows = read_table(content, filename)
    if not rows:
        raise AuditError("The file has no rows")
    first, height, labels, detected = _manual(rows, mapping) if mapping else detect(rows)
    items, skipped = entries(rows, first, detected)
    if not items:
        raise AuditError("No purchase entries with a supplier and a positive total were found")
    has = set(detected)
    findings, notes = check(items, company_gstin, has)
    likely, worth = money(findings)
    dates = sorted(when for e in items if (when := e.when) is not None)
    counts = {
        level: sum(1 for f in findings if f.level == level) for level in ("high", "medium", "low")
    }
    summary = {
        "company_name": company_name.strip()[:200],
        "company_gstin": company_gstin,
        "file": filename[:200],
        "rows_checked": len(items),
        "rows_skipped": skipped,
        "suppliers": len({e.key for e in items}),
        "purchase_value": round(sum(e.total for e in items), 2),
        "period_from": dates[0].isoformat() if dates else "",
        "period_to": dates[-1].isoformat() if dates else "",
        "likely_at_risk": likely,
        "worth_checking": worth,
        "findings": counts,
    }
    public = [f.public() for f in findings]
    return {
        "summary": summary,
        "findings": public[:MAX_FINDINGS],
        "truncated": len(public) > MAX_FINDINGS,
        "notes": notes,
        "columns": [{"index": i, "label": str(label)} for i, label in enumerate(labels)],
        "header_row": first - height + 1 if height else 0,
        "mapping": {name: columns for name, columns in detected.items()},
        "fields": [{"id": name, "label": LABELS[name]} for name in FIELDS],
    }


def _manual(
    rows: list[list[Any]], mapping: dict[str, int | list[int]]
) -> tuple[int, int, list[str], dict[str, list[int]]]:
    """Use columns chosen by a person. The header row is detected the usual way when possible."""
    chosen: dict[str, list[int]] = {}
    for name, value in mapping.items():
        if name not in FIELDS:
            raise AuditError(f"Unknown column field {name}")
        columns = value if isinstance(value, list) else [value]
        if not all(isinstance(c, int) and 0 <= c < 500 for c in columns):
            raise AuditError("Column choices must be column numbers")
        if columns:
            chosen[name] = columns
    if "supplier" not in chosen or "total" not in chosen:
        raise AuditError("Choose at least the supplier and invoice total columns")
    try:
        first, height, labels, _ = detect(rows)
    except AuditError:
        first, height, labels = 0, 0, []
    return first, height, labels, chosen


def parse_mapping(value: str) -> dict[str, int | list[int]] | None:
    if not value.strip():
        return None
    try:
        data = json.loads(value)
    except json.JSONDecodeError as error:
        raise AuditError("The column choices are not valid") from error
    if not isinstance(data, dict):
        raise AuditError("The column choices are not valid")
    return data


# ---------------------------------------------------------------- outputs


LEVEL_NAMES = {"high": "Likely at risk", "medium": "Worth checking", "low": "For information"}


def findings_csv(result: dict[str, Any]) -> str:
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(
        [
            "Level",
            "Check",
            "Supplier",
            "Rows",
            "Invoice numbers",
            "Amount (INR)",
            "Detail",
            "Suggested action",
        ]
    )
    for f in result["findings"]:
        numbers = sorted({e["invoice_no"] for e in f["entries"] if e["invoice_no"]})
        writer.writerow(
            [
                LEVEL_NAMES[f["level"]],
                f["title"],
                _safe_cell(f["supplier"]),
                " ".join(map(str, f["rows"])),
                _safe_cell("; ".join(numbers)),
                f"{f['amount']:.2f}",
                _safe_cell(f["detail"]),
                f["action"],
            ]
        )
    return out.getvalue()


def _safe_cell(value: str) -> str:
    """Stop spreadsheet programs from treating text from the uploaded file as a formula."""
    return "'" + value if value[:1] in ("=", "+", "-", "@", "\t", "\r") else value


REPORT_CSS = """
body{font-family:system-ui,-apple-system,"Segoe UI",Roboto,Arial,sans-serif;
  color:#1f2a25;margin:0;background:#f6f8f6}
main{max-width:960px;margin:0 auto;padding:40px 28px}
.brand{font-weight:750;font-size:22px;color:#193c31}
.brand span{color:#8ca36e}
h1{font-size:30px;margin:18px 0 4px}
.muted{color:#5d6b64}
.hero{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));
  gap:14px;margin:26px 0}
.card{background:#fff;border:1px solid #dfe6e1;border-radius:12px;padding:18px}
.card strong{display:block;font-size:28px;margin-top:6px}
.card.risk{background:#193c31;color:#f5f8eb;border-color:#193c31}
table{width:100%;border-collapse:collapse;background:#fff;border:1px solid #dfe6e1}
td{vertical-align:top;padding:14px;border-top:1px solid #e8eeea;font-size:14px}
td p{margin:6px 0}
.num{text-align:right;white-space:nowrap;font-weight:650}
.action{color:#2f5d4a}
.tag{font-size:12px;padding:3px 8px;border-radius:999px;white-space:nowrap}
.tag.high{background:#fbe4df;color:#8c2f1c}
.tag.medium{background:#fdf0d2;color:#7a5300}
.tag.low{background:#e7efe9;color:#2f5d4a}
ul{margin:6px 0 0;padding-left:18px}
.note{font-size:13px;color:#5d6b64}
footer{margin-top:28px;font-size:12px;color:#5d6b64;line-height:1.6}
@media print{body{background:#fff}details{display:none}main{padding:0}}
"""


def _finding_row(f: dict[str, Any]) -> str:
    e = html.escape
    items = []
    for x in f["entries"][:12]:
        parts = [f"Row {x['row']}"]
        if x["date"]:
            parts.append(e(x["date"]))
        if x["invoice_no"]:
            parts.append("Invoice " + e(x["invoice_no"]))
        if x["voucher_no"]:
            parts.append("Voucher " + e(x["voucher_no"]))
        parts.append(inr(x["total"]))
        items.append("<li>" + " · ".join(parts) + "</li>")
    if len(f["entries"]) > 12:
        items.append(f"<li>and {len(f['entries']) - 12} more</li>")
    amount = inr(f["amount"]) if f["amount"] else "—"
    level = f["level"]
    return (
        f"<tr><td><span class='tag {level}'>{LEVEL_NAMES[level]}</span></td>"
        f"<td><strong>{e(f['title'])}</strong><br>{e(f['supplier'])}"
        f"<p>{e(f['detail'])}</p><p class='action'>{e(f['action'])}</p>"
        f"<details><summary>Entries</summary><ul>{''.join(items)}</ul></details></td>"
        f"<td class='num'>{amount}</td></tr>"
    )


def report_html(result: dict[str, Any]) -> str:
    s = result["summary"]
    e = html.escape
    who = e(s["company_name"] or "Your company")
    period = "Dates not available"
    if s["period_from"]:
        period = f"{_day(s['period_from'])} to {_day(s['period_to'])}"
    counts = s["findings"]
    rows = "".join(_finding_row(f) for f in result["findings"])
    rows = rows or "<tr><td>No issues found by these checks.</td></tr>"
    notes = "".join(f"<li>{e(n)}</li>" for n in result["notes"])
    parts = [
        "<!doctype html>",
        '<html lang="en"><head><meta charset="utf-8">',
        '<meta name="viewport" content="width=device-width, initial-scale=1">',
        f"<title>Invoice audit · {who}</title><style>{REPORT_CSS}</style></head>",
        "<body><main>",
        '<div class="brand">p<span>·</span> parakh</div>',
        f"<h1>Invoice audit · {who}</h1>",
        f'<p class="muted">{e(s["file"])} · {period} · '
        f"{s['rows_checked']:,} purchase entries · {s['suppliers']:,} suppliers · "
        f"purchases of {inr(s['purchase_value'])}</p>",
        '<div class="hero">',
        f'<div class="card risk">Likely at risk<strong>{inr(s["likely_at_risk"])}</strong>'
        f"{counts['high']} findings</div>",
        f'<div class="card">Worth checking<strong>{inr(s["worth_checking"])}</strong>'
        f"{counts['medium']} findings</div>",
        f'<div class="card">For information<strong>{counts["low"]}</strong>findings</div>',
        "</div>",
        f"<ul class='note'>{notes}</ul>" if notes else "",
        f"<p class='note'>Showing the first {MAX_FINDINGS:,} findings. "
        "Download the CSV for the rest.</p>"
        if result.get("truncated")
        else "",
        f"<table><tbody>{rows}</tbody></table>",
        "<footer>Findings are flags for review, not conclusions. Confirm each one against "
        "the original bill and your books before acting. “Likely at risk” counts the "
        "extra copies of repeated bills and GST on invalid GSTINs. “Worth checking” counts "
        "other entries that need a look. Each entry's money is counted once. "
        f"{s['rows_skipped']:,} rows were skipped (totals, blank, zero or negative amounts). "
        "The file was processed without being stored.</footer>",
        "</main></body></html>",
    ]
    return "\n".join(parts)


def _day(value: str) -> str:
    return datetime.strptime(value, "%Y-%m-%d").strftime("%d %b %Y") if value else ""
