# Invoice audit

Check a company's purchase register for money at risk: bills entered twice,
invalid or missing supplier GSTINs and GST charged under the wrong head. The
result is a one-page report with two totals, **likely at risk** and **worth
checking**, plus every finding with its rows in the file.

It needs no setup, accounts or ERP connection. The register is checked in
memory and nothing from it is stored.

## Try it

Open **[Invoice audit](http://127.0.0.1:8088/#audit)** and select **Try the
sample register**. The sample is a fictional Tally-style register with known
problems planted in it. Download the report or the findings CSV.

From a terminal:

```bash
.venv/bin/durable-engine audit src/durable_engine/business/audit-sample.csv \
  --company-gstin 24AAJCS4402R1Z0 --company-name "Sabarmati Components" \
  --report audit-report.html --csv audit-findings.csv
```

The sample's companies and GSTINs are invented.

## Export a register from TallyPrime

1. Open the **Purchase Register** (under Display More Reports → Account Books)
   and choose the period, for example the last six months.
2. If your version offers it, configure the report to show voucher details such
   as the supplier invoice number, supplier invoice date and party GSTIN. The
   more of these columns the export has, the more checks can run.
3. Export to **Excel (.xlsx)** or **CSV**. Menu names differ between TallyPrime
   versions. Other accounting software works the same way if it can export one
   row per purchase voucher.

Save `.xls` files as `.xlsx` or CSV first. Files may be up to 10 MiB and
50,000 rows.

## Columns

Parakh finds the header row (title rows above it and two-row headers are fine)
and recognizes common names such as *Particulars*, *Party's Name*, *Supplier
Invoice No.*, *Bill No.*, *GSTIN/UIN*, *Input CGST*, *IGST* and *Gross Total*.
Several tax or purchase columns, for example one per rate, are added together.

Only the **supplier** and **invoice total** are required. Open **Columns used**
under the result to check each field and run again with corrected choices.
Through the API, send `mapping` as JSON, for example
`{"supplier": [1], "invoice_no": [4], "total": [12]}`, using zero-based
column numbers.

## Checks

| Check | Level | What it means |
|---|---|---|
| Same invoice entered more than once | Likely at risk | One supplier's invoice number appears on several vouchers. |
| Invoice numbers that differ only in punctuation or zeros | Likely at risk | `DB-0907` and `DB/907` from one supplier. |
| Same amount within 10 days | Likely at risk, or worth checking | Same supplier and amount. Likely when bill numbers are missing or equal; worth checking when they differ. |
| Invalid supplier GSTIN | Likely at risk when GST was charged | Fails the GSTIN format, state code or check character. |
| GST charged but no supplier GSTIN | Worth checking | Input tax credit needs a registered supplier. |
| Tax type does not match the supplier's state | Worth checking | IGST within your state, or CGST/SGST from another state. Needs your company GSTIN. Place-of-supply rules (some services, SEZ) can make this correct. |
| CGST and SGST are not equal | Worth checking | Usually an entry error. |
| One supplier under several names | Worth checking | One GSTIN on several ledgers hides repeated bills. |
| Unusually large bill for this supplier | For information | At least three times the supplier's median and ₹50,000. |
| Entries without a supplier invoice number | For information | Repeated bills can then be found only by amount and date. |

Suppliers are matched by GSTIN when a valid one appears on any of their rows,
and otherwise by name. Rows with zero or negative totals, blank suppliers and
totals rows are skipped and counted.

**Likely at risk** adds the extra copies of repeated bills and the GST on
invalid GSTINs. **Worth checking** adds the other flagged entries' gross totals
(repeated amounts) or GST (tax findings). Each entry's money is counted once,
under the higher level.

## Boundaries

- Findings are flags for review, not conclusions. Confirm each one against the
  bill and the books before acting.
- The audit sees only the register. Overbilling against purchase orders and
  goods received needs those documents; use **Invoices** for three-way
  matching.
- GSTINs are checked for structure and check character, not against the GST
  portal. Configure the GST lookup in **Invoices → Email & GST** for live
  registration status.
- The checks have been tested on generated registers. Real exports vary;
  report any column the audit does not recognize so it can be added.

## API

`POST /v1/business/audit` takes `multipart/form-data` with `file` and the
optional `company_gstin`, `company_name` and `mapping`. It returns the summary,
findings, detected columns, `report_html` and `findings_csv`. Administrators
and managers may run it. `GET /v1/business/audit/sample` downloads the
fictional sample.
