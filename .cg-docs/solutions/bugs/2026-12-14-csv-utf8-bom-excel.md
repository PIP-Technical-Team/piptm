---
date: 2026-12-14
title: "CSV Unicode labels misinterpreted when opened in Excel"
category: "bugs"
type: "bug"
language: "R"
tags: [csv, excel, utf8, bom, encoding, unicode, download, plumber]
root-cause: "CSV downloads lacked a UTF-8 BOM, allowing spreadsheet software to misidentify their encoding"
severity: "P1"
test-written: "yes"
fix-confirmed: "yes"
red-phase-confirmed: "yes"
expected-behavior-source: "user-requirement"
test-gap: "fixture-gap"
---

# CSV Unicode Labels Misinterpreted When Opened in Excel

## Symptom

Household-size labels containing an en dash were reported to display as
garbled characters when downloaded as CSV and opened in Excel. A real Angola
2018 table, `AGO_2018_IDREA_CON_ALL`, reproduced the reported text when its
UTF-8 CSV bytes were interpreted as Windows-1252. The locally resolved release
was `20260401_TEST`.

## Expected Behavior Source

User requirement: downloaded table labels must remain readable in the target
Excel environment. The original Unicode labels must also survive a UTF-8
round-trip without altering the first column name.

## Root Cause

The `/table/download` CSV response contained UTF-8 text but no UTF-8 byte-order
mark. The HTTP charset header does not travel inside the saved file, and an
application that interprets its UTF-8 bytes as Windows-1252 produces mojibake.
This decoding mismatch was reproduced; Excel itself was not tested.

## Reproduction Test

`tests/testthat/test-api-table-download.R` contains the test `CSV download
marks UTF-8 and preserves real household size labels`. It requests the actual
Angola survey table, downloads it, checks for BOM bytes `EF BB BF`, and checks
the first column and household-size labels after UTF-8 parsing. It requires a
configured `PIPTM_ARROW_ROOT` and skips when real survey data is unavailable.
Before the fix, the BOM assertion failed with actual bytes `70 69 70`.

## Test Gap

fixture-gap: existing download tests used ASCII labels and did not exercise a
real Unicode category or the encoding marker needed for Excel detection.

## Fix

The CSV branch of `inst/plumber/plumber.R` now writes a UTF-8 BOM:

```r
data.table::fwrite(tbl, tmp, bom = TRUE)
```

The RDS branch is unchanged. The real-data regression and all 13 existing
download test blocks passed after the change. Direct opening in the target
Excel environment and compatibility with external CSV consumers were not
verified by these tests.

## Lessons Learned

The fixture-gap shows that ASCII-only CSV tests cannot detect Unicode encoding
and spreadsheet interoperability issues. Include real Unicode labels and
assert the encoding marker and parsed column names, while separately checking
target spreadsheet applications and downstream consumers where possible.

## Related

- [Earlier download serializer and headers bug](2026-10-16-table-download-serializer-and-swagger-body.md)
