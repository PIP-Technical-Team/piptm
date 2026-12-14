# Execution Report: Export Paired `<varname>_code` and `<varname>_label` Columns in `/table/download`

- **Plan reference**: `.cg-docs/plans/2026-12-14-table-download-covariate-codes-and-labels.md`
- **Active deviation policy**: `ask` (stored: `ask`, runtime override: none)
- **Date started**: 2026-12-14

## Completed Steps / Phases

- **Phase 1: Flattener Implementation & Unit Tests** (2026-12-14)
  - Step 1: Updated `flatten_table_response()` and `.flatten_single_survey()` in `R/table_flatten.R` to emit `<varname>_code` and `<varname>_label` for each active layout slot, preserve typed codes (`NA` when `null`), harmonize code column types across multi-survey payloads, and validate `<varname>_code` / `<varname>_label` against header/measure collisions.
  - Step 2: Updated and expanded unit tests in `tests/testthat/test-table-response.R` (21 test blocks, 258 assertions passing, 0 failures).

## Deviations

- None.

## Accepted Exceptions

- None.

## Evidence Table

| ID | Phase | Evidence Required | Command/Artifact | Required | Status |
|----|-------|-------------------|------------------|----------|--------|
| V1 | 1 | `flatten_table_response()` unit tests pass for 0, 1, 2, 3, and 4 active slots, multi-survey stacking, missing (`null`) / unmatched codes, and `<varname>_code` / `<varname>_label` collision rejection | `Rscript -e "testthat::test_file('tests/testthat/test-table-response.R')"` (21 blocks, 258 passed, 0 failed) | yes | passed |
| V2 | 2 | `POST /table/download` endpoint tests pass for CSV (including UTF-8 BOM + real Angola `hsize_group_code`/`hsize_group_label` when `PIPTM_ARROW_ROOT` is available) and RDS, `NR` preservation, and 400 error paths | `Rscript -e "testthat::test_file('tests/testthat/test-api-table-download.R')"` | yes | pending |
| V3 | final | Updated roxygen docs (`man/flatten_table_response.Rd`, `man/dot-flatten_single_survey.Rd`), `docs/api-contract.md`, and `NEWS.md` match the `<varname>_code` + `<varname>_label` contract | `Rscript -e "devtools::document()"` + artifact inspection | yes | pending |

## Constraints Check

| ID | Phase | Constraint | Check | Status |
|----|-------|------------|-------|--------|
| C1 | 1 | `flatten_table_response()` remains strictly stateless, registry-free, and Arrow-free; codes and labels come only from `cell[[slot]]$code` and `cell[[slot]]$label` | Verified in `R/table_flatten.R` and `test-table-response.R` | passed |
| C2 | 1 | Missing codes (`code: null` with `label: "Unknown"`) remain `NA` in `<varname>_code` and `"Unknown"` in `<varname>_label` — never substitute label into code or vice versa | Verified on `three_covariates_post_format.json` row 20 and 4-slot test | passed |
| C3 | 2 | Measure strings (`"4.50"`, `"NR"`, `NA_character_`), 6 leading header columns, and CSV UTF-8 BOM (`EF BB BF`) are preserved without regression | `test-api-table-download.R` assertions | pending |

## Remaining Uncertainty

- Phase 2 endpoint tests (`test-api-table-download.R`) and documentation updates (`man/`, `docs/api-contract.md`, `NEWS.md`) remain to be executed in Phase 2.

## Final Status

`blocked` (full-suite completion gate; see resume evidence below)

## Phase 2 Resume Evidence (2026-12-14)

- Step 3: Updated CSV/RDS expectations to paired category columns and exercised
  the real Angola one-slot and four-slot NR download paths. Fixed test setup
  to initialize the configured manifest and Arrow roots after other tests
  reset package state.
- Step 4: Updated API contract and NEWS. R 4.5.1 documentation generation
  failed because xfun was missing; generation succeeded using R 4.4.1 with a
  warning that roxygen2 7.3.2 is older than the package's recorded 7.3.3.
  Generated flatten_table_response.Rd was inspected; unrelated generated
  changes were removed during the preceding implementation turn.
- V2 and C3: targeted endpoint run passed 125 assertions in 14 blocks with
  no skips. Combined API/flattener run passed 1,367 assertions in 119 blocks.
- V3: documentation generation and inspection completed. The internal helper
  Rd had no changed documentation content to regenerate.
- Unfiltered devtools::test(reporter='silent') gate: 536 blocks, 3,030 passing
  assertions, 3 failed assertions, 1 error, 5 skipped blocks. This is not a
  clean gate. The failing tests were rerun and reproduced separately.
- test-error-coverage-audit.R:191,200: six unallowlisted cli_abort calls in
  R/cell_explanation.R (two failed assertions).
- test-errors.R:231: expected unreadable-filter error, received unavailable
  survey error (one failed assertion).
- test-table-maker-suppression.R:174: gender is both the analysis variable and
  disaggregation dimension, rejected by shared parameter validation (error).
- These failures are outside modified download paths; a clean pre-change
  full-suite baseline was not established, so they are not claimed proven
  pre-existing. No unrelated source or expectations were changed to hide them.
- git diff --check passed. IDE get_errors is unavailable in this toolset.
- Excel, external CSV consumers, and external client migration remain unverified.
- Completion status was returned to active with completed-phases [1]; phase 2
  cannot be marked complete until the full-suite gate is resolved or the user
  explicitly accepts an exception. No exception has been accepted.
