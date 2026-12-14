---
date: 2026-12-14
depth: light
parent-review: .cg-docs/reviews/2026-12-14-table-download-covariate-codes-and-labels-review.md
type: verification
findings:
  P1.1: fixed
---

# Verification Review: Paired Covariate Code/Label Exports

## Scope and Policy

- Explicit mode: verify. Autofix disabled; no implementation changes made.
- Parent exists and tracks all eleven prior findings as fixed.
- Dispatched only cg-code-quality and cg-testing; both returned usable results.
- Reviewed eleven code/test/package-documentation paths plus the new boundary
  test file. Active-state differences were context only. No generated view
  contents were read.
- P0/P1 always report. P2/P3 within explicitly fixed functions/blocks suppressed;
  cross-file breakage always report. One P2 validation-block observation fell
  within the fixed scalar-validation scope and was suppressed under this rule.
- User-approved follow-up policy governs exact string code preservation and
  producer wrappers, rather than the earlier plan's string normalization.

## Findings

Parsed 1 finding ID: P1: 1, P0/P2/P3: 0. Verification has not converged.

### P1.1: Numeric-only double category identifiers lose precision in CSV

- Reviewer: cg-testing.
- Locations: R/table_flatten.R:371-373 and inst/plumber/plumber.R:945.
- Numeric-only double code columns retain their numeric type. The CSV branch
  then writes them using default data.table::fwrite numeric formatting, bypassing
  the round-trip-safe conversion used for mixed numeric/character code columns.
- Read-only boundary probe confirmed that the distinct double codes
  1.234567890123456 and 1.234567890123457 both serialize as 1.23456789012346.
  These are crafted identifier boundary values, not observed survey results.
- Why: distinct category identifiers can collapse in the downloaded CSV even
  though in-memory flattening and RDS output preserve them. The original
  precision fix is incomplete at the CSV serialization boundary.
- Fix: apply round-trip-safe formatting to double category-code columns in
  the CSV branch only, preserving RDS types, survey headers, measure formatting,
  and NR. Add a numeric-only CSV regression asserting distinct codes and exact
  numeric round trips.
- Existing precision tests cover mixed-type promotion, not this numeric-only
  CSV-writing path. A green suite does not refute the reproduced defect.

## Checks and Limits

- Orchestrator independently reran the unfiltered package suite with real
  manifest and Arrow paths configured: 544 blocks, 3,150 passing assertions,
  zero failures/errors, five skipped blocks. No new failing test was written
  in this verification-only run.
- Prior gate failures no longer occur. No statistical calculations or
  suppressed estimates were modified during verification.
- .Rbuildignore excludes .cg-docs and the three requested example CSV files.
- No Excel application or external-client verification performed.
- Parent review remains a historical record; this child finding is open.

## Handoff

Use this report explicitly with fix triage. Only CSV serialization needs a
targeted precision fix; preserve inferred code types in RDS. Strong boundary
reasoning at high effort is appropriate; bounded documentation can use a
lower-cost coding-capable option at medium effort. Availability varies by
platform/date, and model/effort selection remains with the user.
