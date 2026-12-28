"""Invoice audit: purchase register parsing, checks, outputs and the dashboard API."""

import csv
import io
import json
from datetime import datetime

import pytest
from aiohttp import FormData
from aiohttp.test_utils import TestClient, TestServer
from openpyxl import Workbook

from durable_engine.business import audit
from durable_engine.dashboard.server import create_app

SAMPLE = audit.SAMPLE.read_bytes()


def by_rule(result):
    found = {}
    for finding in result["findings"]:
        found.setdefault(finding["rule"], []).append(finding)
    return found


def test_sample_register_finds_each_planted_problem():
    result = audit.run(SAMPLE, "register.csv", company_gstin=audit.SAMPLE_GSTIN)
    s = result["summary"]
    assert s["rows_checked"] == 25 and s["rows_skipped"] == 1  # the Grand Total row
    assert (s["period_from"], s["period_to"]) == ("2025-04-03", "2025-09-22")
    rules = by_rule(result)
    duplicate = rules["duplicate_invoice"][0]
    assert duplicate["supplier"] == "Narmada Steel Traders" and duplicate["amount"] == 218300
    assert rules["similar_invoice_number"][0]["supplier"] == "Deccan Bearings"
    same = {f["supplier"]: f["level"] for f in rules["same_amount_close_dates"]}
    # One freight entry has no bill number: likely. Different bill numbers: worth checking.
    assert same == {"Sabar Logistics": "high", "Rivermill Packaging": "medium"}
    assert rules["invalid_gstin"][0]["amount"] == 13380
    assert rules["missing_gstin"][0]["supplier"] == "Shree Hardware Stores"
    assert {f["supplier"] for f in rules["wrong_tax_type"]} == {
        "Aravalli Tools",
        "Rivermill Packaging",
    }
    assert rules["cgst_sgst_mismatch"][0]["rows"] == [17]
    assert "Kaveri Polymers Pvt Ltd" in rules["one_gstin_many_names"][0]["detail"]
    assert rules["unusual_amount"][0]["amount"] == 0
    # Money is counted once per entry: three repeated bills plus GST on the invalid GSTIN.
    assert s["likely_at_risk"] == 218300 + 89680 + 23600 + 13380
    assert s["worth_checking"] == 55460 + 27450 + 7740 + 7020 + 2160
    assert [f["level"] for f in result["findings"]] == sorted(
        (f["level"] for f in result["findings"]), key=["high", "medium", "low"].index
    )


def test_tax_state_check_needs_company_gstin():
    result = audit.run(SAMPLE, "register.csv")
    assert "wrong_tax_type" not in by_rule(result)
    assert any("company GSTIN" in note for note in result["notes"])
    with pytest.raises(audit.AuditError, match="company GSTIN"):
        audit.run(SAMPLE, "register.csv", company_gstin="24AAJCS4402R1Z9")


def xlsx(rows):
    book = Workbook()
    sheet = book.active
    for row in rows:
        sheet.append(row)
    out = io.BytesIO()
    book.save(out)
    return out.getvalue()


def test_excel_two_row_header_dates_and_indian_amounts():
    good = "24AAKFR4821M1ZX"
    content = xlsx(
        [
            ["Example Traders (fictional)"],
            ["Purchase Register"],
            [None, None, "Supplier", "Supplier", None, None],
            ["Date", "Party's Name", "Bill No.", "Bill Date", "GSTIN/UIN", "Invoice Value"],
            [datetime(2025, 6, 2), "Rivermill Packaging", "A-17", "1-Jun-25", good, "1,18,000.00"],
            [datetime(2025, 6, 4), "Rivermill Packaging", "a 17", "1-Jun-25", good, 118000],
            [datetime(2025, 6, 9), "Other Supplier", "B-1", "", "", "(500.00)"],
            [None, "Grand Total", None, None, None, 236000],
        ]
    )
    result = audit.run(content, "register.xlsx")
    labels = {f: [result["columns"][i]["label"] for i in c] for f, c in result["mapping"].items()}
    assert labels["supplier"] == ["Party's Name"]
    assert labels["invoice_no"] == ["Supplier Bill No."]
    assert labels["invoice_date"] == ["Supplier Bill Date"]
    assert result["summary"]["rows_checked"] == 2  # negative and total rows are skipped
    assert result["summary"]["rows_skipped"] == 2
    # "A-17" and "a 17" are one bill typed differently.
    duplicate = by_rule(result)["similar_invoice_number"][0]
    assert duplicate["level"] == "high"
    assert duplicate["amount"] == 118000 and duplicate["rows"] == [5, 6]
    assert result["summary"]["period_from"] == "2025-06-01"
    assert any("GSTIN" not in n and "CGST" in n for n in result["notes"])


def test_people_can_choose_columns_when_detection_is_wrong():
    content = b"Vendor Ref,Bill,Amt\nAcme,X1,100\nAcme,X1,100\n"
    with pytest.raises(audit.AuditError, match="supplier and invoice total"):
        audit.run(content, "register.csv")
    result = audit.run(
        content, "register.csv", mapping={"supplier": 0, "invoice_no": [1], "total": [2]}
    )
    assert by_rule(result)["duplicate_invoice"][0]["rows"] == [2, 3]
    with pytest.raises(audit.AuditError, match="at least the supplier"):
        audit.run(content, "register.csv", mapping={"supplier": [0]})
    with pytest.raises(audit.AuditError, match="Unknown column"):
        audit.run(content, "register.csv", mapping={"supplier": [0], "total": [2], "x": [1]})


@pytest.mark.parametrize(
    ("text", "value"),
    [
        ("1,18,000.00", 118000.0),
        ("₹ 2,000", 2000.0),
        ("Rs. 450.50", 450.5),
        ("5,000.00 Dr", 5000.0),
        ("5,000.00 Cr", -5000.0),
        ("(500)", -500.0),
        ("-75", -75.0),
        ("n/a", None),
        ("", None),
    ],
)
def test_amount_formats(text, value):
    assert audit.parse_amount(text) == value


def test_indian_grouping_and_rejected_files():
    assert audit.inr(12345678.4) == "₹1,23,45,678"
    assert audit.inr(999) == "₹999"
    with pytest.raises(audit.AuditError, match="save it as .xlsx"):
        audit.run(b"x", "old.xls")
    with pytest.raises(audit.AuditError, match="Excel .xlsx file or a CSV"):
        audit.run(b"x", "register.pdf")
    with pytest.raises(audit.AuditError, match="could not be read"):
        audit.run(b"not a zip", "register.xlsx")


def test_outputs_escape_text_from_the_file():
    content = (
        b"Particulars,Supplier Invoice No.,Gross Total\n"
        b"<script>alert(1)</script>,=HYPERLINK(1),100\n"
        b"<script>alert(1)</script>,=HYPERLINK(1),100\n"
    )
    result = audit.run(content, "register.csv", company_name="<b>Co</b>")
    page = audit.report_html(result)
    assert "<script>alert" not in page and "&lt;script&gt;" in page
    assert "<b>Co</b>" not in page
    rows = list(csv.reader(io.StringIO(audit.findings_csv(result))))
    assert rows[0][0] == "Level"
    assert rows[1][4] == "'=HYPERLINK(1)"


async def test_audit_api_runs_in_memory_and_serves_the_sample(tmp_path, monkeypatch):
    monkeypatch.setenv("DURABLE_ENGINE_EXAMPLES", "0")
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        sample = await client.get("/v1/business/audit/sample")
        assert sample.status == 200 and (await sample.read()) == SAMPLE
        form = FormData()
        form.add_field("file", SAMPLE, filename="register.csv", content_type="text/csv")
        form.add_field("company_gstin", audit.SAMPLE_GSTIN)
        form.add_field("company_name", "Sabarmati Components")
        response = await client.post("/v1/business/audit", data=form)
        assert response.status == 200, await response.text()
        body = await response.json()
        assert body["summary"]["likely_at_risk"] == 344960
        assert "Sabarmati Components" in body["report_html"]
        assert body["findings_csv"].startswith("Level,Check")
        # Nothing from the register is written to the workspace.
        assert not any(b"Narmada" in p.read_bytes() for p in tmp_path.rglob("*") if p.is_file())

        form = FormData()
        form.add_field("file", SAMPLE, filename="register.csv", content_type="text/csv")
        form.add_field("mapping", json.dumps({"supplier": [1], "total": [12]}))
        response = await client.post("/v1/business/audit", data=form)
        assert response.status == 200
        assert (await response.json())["mapping"] == {"supplier": [1], "total": [12]}

        form = FormData()
        form.add_field("file", b"nothing useful", filename="register.csv", content_type="text/csv")
        response = await client.post("/v1/business/audit", data=form)
        assert response.status == 400
        assert "supplier and invoice total" in (await response.json())["error"]


async def test_audit_permissions(tmp_path, monkeypatch):
    accounts = []
    for role in ("partner", "operator", "viewer", "manager"):
        accounts.append({"role": role, "token_env": role.upper() + "_PASS", "id": role})
        if role == "partner":
            accounts[-1]["partner_id"] = "acme"
        monkeypatch.setenv(role.upper() + "_PASS", "secret-" + role)
    monkeypatch.setenv("DURABLE_ENGINE_TOKEN", "admin-secret")
    monkeypatch.setenv("DURABLE_ENGINE_ACCOUNTS", json.dumps(accounts))
    monkeypatch.setenv("DURABLE_ENGINE_EXAMPLES", "0")
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        for token, status in (
            ("secret-partner", 403),
            ("secret-viewer", 403),
            ("secret-operator", 403),
            ("secret-manager", 200),
            ("admin-secret", 200),
        ):
            form = FormData()
            form.add_field("file", SAMPLE, filename="register.csv", content_type="text/csv")
            response = await client.post(
                "/v1/business/audit", data=form, headers={"Authorization": "Bearer " + token}
            )
            assert response.status == status, (token, await response.text())
