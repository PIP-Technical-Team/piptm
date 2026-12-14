---
date: 2026-12-14
title: "Export paired <varname>_code and <varname>_label columns in /table/download"
status: active
scope: "Standard"
brainstorm: null
language: "R"
estimated-effort: "small"
deviation-policy: "ask"
execution-report: ".cg-docs/work-reports/2026-12-14-table-download-covariate-codes-and-labels.md"
completed-phases: [1]
current-phase: 2
artifact-schema-version: 1
phases: 2
tags: [api, plumber, table-download, approach-c, csv, rds, covariates, codes-and-labels]
---

# Plan: Export Paired `<varname>_code` and `<varname>_label` Columns in `/table/download`

## Objective

Update `flatten_table_response()` and `POST /table/download` so that every active
covariate layout slot (`superRow`, `row`, `superColumn`, `column`) is exported as
two adjacent columns — `<varname>_code` (the category code from the `/table`
cell object) and `<varname>_label` (the descriptive category label) — in both CSV
and RDS downloads.

## Context

Currently, `flatten_table_response()` (`R/table_flatten.R`) emits a single
character column per active layout slot, named `<varname>` and populated only
with `cell[[slot]]$label`. The `cell[[slot]]$code` value already present in the
Approach C `/table` response is discarded during flattening.

Analysts who download CSV or RDS tables need both the stable category code (e.g.
`2`) for programmatic filtering/joining and the human-readable category label
(e.g. `"2–3 persons"`) for display and reporting. Exporting `<varname>_code` and
`<varname>_label` side by side for every active covariate satisfies both use
cases without requiring a second download format or registry lookup in
`/table/download`.

Key invariants from prior work and Brain learnings:
- `flatten_table_response()` must remain strictly stateless, registry-free, and
  Arrow-free (`R/table_flatten.R:1-11`).
- Missing category codes (`code: null` in JSON, e.g. when `label: "Unknown"`)
  must remain `NA` in `<varname>_code` while preserving `"Unknown"` in
  `<varname>_label`. Never reconstruct codes from labels or substitute one for
  the other.
- Unmatched non-missing codes (where `/table` sets `code = <val>` and
  `label = "<val>"`) preserve both values as supplied in the cell object.
- Formatted measure strings (`"4.50"`, `"NR"`, `NA_character_`) must never be
  coerced to numeric.
- CSV downloads must preserve the UTF-8 BOM (`EF BB BF`) added in
  `inst/plumber/plumber.R`.

## Requirements

| ID | Requirement | Source |
|----|-------------|--------|
| R1 | For each active layout slot in visual-hierarchy order (`superRows` -> `rows` -> `superColumns` -> `columns`), `flatten_table_response()` emits two adjacent columns: `<varname>_code` followed immediately by `<varname>_label` | User request |
| R2 | `<varname>_code` preserves the cell's `code` value from `cell[[slot]]$code` without consulting the registry or reconstructing from `label`; when all non-missing codes for a slot in a survey are integer-coercible whole numbers, the column is `integer` (`NA_integer_` when `null`), otherwise `double` if numeric, or `character` (`NA_character_` when `null`); multi-survey `rbindlist()` promotes types cleanly if needed | User request #1, #2 |
| R3 | `<varname>_label` is a `character` column preserving `cell[[slot]]$label` (`NA_character_` when `null` or missing); missing codes with `"Unknown"` label yield `<varname>_code = NA` and `<varname>_label = "Unknown"` | User request #2 |
| R4 | Column-name validation rejects duplicate `active_varnames`, duplicate `measures`, and any collision between `header_cols`, `active_varnames`, the generated `<varname>_code` / `<varname>_label` column names, and `measures` | User request #3 |
| R5 | National tables (0 active slots), 6 leading header columns, measure string formatting (`"NR"`), CSV UTF-8 BOM, and RDS export behavior remain unchanged | User request #5, #6, #7 |
| R6 | Unit and endpoint tests in `tests/testthat/test-table-response.R` and `tests/testthat/test-api-table-download.R` are updated and expanded to cover 1–4 covariates, all layout slots, CSV/RDS, multi-survey stacking, missing/unmatched categories, column-name collisions, `NR` values, and real Angola survey data | User request |
| R7 | Roxygen documentation (`R/table_flatten.R`, `man/flatten_table_response.Rd`, `man/dot-flatten_single_survey.Rd`), `docs/api-contract.md`, and `NEWS.md` are updated to document the `<varname>_code` + `<varname>_label` schema | User request #4 |

## Implementation Steps

## Phase 1: Flattener Implementation & Unit Tests

### 1. Update `flatten_table_response()` and `.flatten_single_survey()` in `R/table_flatten.R`
- **Requirements**: R1, R2, R3, R4, R5
- **Files**: `R/table_flatten.R`
- **Details**:
  - In `.flatten_single_survey(s)`:
    - Validate each active cell slot object `slot_val <- cell[[c_slot]]`: when
      non-`NULL`, it must be a list (`!is.data.frame(slot_val)`). Reject vector
      `code` or `label` fields (`length > 1L`) with a clear `cli::cli_abort()`
      message.
    - Extract `slot_val$code` per cell:
      - Treat `NULL`, empty (`length == 0L`), `NA`, or literal `"NA"` / `"null"`
        as missing (`NA`).
      - Preserve scalar codes per slot across `n_cells`: if all non-missing code
        values are integer-coercible whole numbers (numeric with
        `floor(x) == x` or character matching `"^-?[0-9]+$"`), build an
        `integer` vector (`NA_integer_` for missing); else if all non-missing
        values are finite numeric, build a `double` vector (`NA_real_` for
        missing); otherwise build a `character` vector (`NA_character_` for
        missing).
    - Extract `slot_val$label` per cell into a `character` vector (`NA_character_`
      when `NULL`, empty, or `NA`).
    - Compute the pair of column names for each active `v_name` in
      `active_varnames`: `paste0(v_name, "_code")` and
      `paste0(v_name, "_label")`.
    - Update collision validation: check that `active_varnames` and the expanded
      `dim_col_names` (`<varname>_code`, `<varname>_label`) do not collide with
      `header_cols` or `measures_vec`, and that `measures_vec` does not collide
      with `header_cols`, `active_varnames`, or `dim_col_names`.
    - Append `cols_list[[paste0(v_name, "_code")]]` and
      `cols_list[[paste0(v_name, "_label")]]` in `active_cell_slots` order
      (`superRow`, `row`, `superColumn`, `column`) before appending measure
      columns.
  - In `flatten_table_response(data)`:
    - If multiple surveys have different storage modes for the same
      `<varname>_code` column (e.g., integer in survey 1 vs character in survey
      2), harmonize that column to `character` across `survey_tables` before
      `data.table::rbindlist(survey_tables, use.names = TRUE, fill = FALSE)` so
      stacking never fails or coerces unpredictably.
- **Test Scenarios**: 0 slots (national), 1 slot (`column`, `row`), 2 slots
  (`row` + `superRow`, `column` + `superColumn`), 3 slots
  (`three_covariates_post_format.json`), 4 slots (`superRow`, `row`,
  `superColumn`, `column`), missing `code = NULL` with `label = "Unknown"`,
  unmatched non-missing code (`code = 99L, label = "99"`), string code
  (`code = "Q1"`), collision between measure name and `<varname>_code` /
  `<varname>_label`.
- **Tests**: `tests/testthat/test-table-response.R`
- **Acceptance criteria**: `.flatten_single_survey()` and
  `flatten_table_response()` emit `<varname>_code` and `<varname>_label` in
  exact visual-hierarchy order and pass all unit tests.

### 2. Update and expand unit tests in `tests/testthat/test-table-response.R`
- **Requirements**: R1, R2, R3, R4, R5, R6
- **Files**: `tests/testthat/test-table-response.R`
- **Details**:
  - Update existing `flatten_table_response()` tests to expect paired
    `<varname>_code` and `<varname>_label` columns (e.g.,
    `educat4_code`, `educat4_label`, `area_code`, `area_label`, `gender_code`,
    `gender_label` for the 3-covariate fixture).
  - Assert that in `three_covariates_post_format.json`, row 1 has
    `educat4_code = 1L`, `educat4_label = "None"`, `area_code = 0L`,
    `area_label = "Rural"`, `gender_code = 0L`, `gender_label = "Female"`, and
    row 20 has `educat4_code = NA_integer_` and `educat4_label = "Unknown"`.
  - Add unit tests covering:
    - All 4 layout slots active simultaneously (`superRow`, `row`,
      `superColumn`, `column`).
    - Unmatched category codes and missing labels (`label = NULL` ->
      `NA_character_` while `code` is preserved).
    - Measure name colliding with `<varname>_code` or `<varname>_label`
      (aborts with `rlang_error`).
- **Test Scenarios**: happy path (1–4 slots), missing/unmatched codes, collision
  errors.
- **Tests**: `Rscript -e "testthat::test_file('tests/testthat/test-table-response.R')"`
- **Acceptance criteria**: All tests in `test-table-response.R` pass with 0
  failures.

## Phase 2: Endpoint Tests & Contract Documentation

### 3. Update and expand `/table/download` endpoint tests in `tests/testthat/test-api-table-download.R`
- **Requirements**: R1, R2, R3, R5, R6
- **Files**: `tests/testthat/test-api-table-download.R`
- **Details**:
  - Update `.dl_data` expectations in `test-api-table-download.R` from `gender`
    to `gender_code` and `gender_label` across CSV and RDS tests.
  - In the RDS test, assert `df$gender_code` is integer `c(0L, 1L)` and
    `df$gender_label` is character `c("Female", "Male")`.
  - In the 3-covariate fixture round-trip test, assert both CSV and RDS contain
    `educat4_code`, `educat4_label`, `area_code`, `area_label`, `gender_code`,
    `gender_label`, and verify row 20 preserves `NA` for `educat4_code` (`""` in
    CSV when read as character, `NA_integer_` in RDS) alongside `"Unknown"` for
    `educat4_label`.
  - In the real Angola survey test (`AGO_2018_IDREA_CON_ALL` with
    `column = "hsize_group"`), assert the CSV contains UTF-8 BOM (`EF BB BF`),
    `hsize_group_code` (`1:4`), and `hsize_group_label` (including
    `"2–3 persons"` and `"4–6 persons"`), and also verify a 4-slot real-data
    request with `NR` cells preserves `"NR"` alongside all 4 `<var>_code` and
    `<var>_label` pairs.
- **Test Scenarios**: CSV & RDS round-trip, UTF-8 BOM + real Angola data with
  and without `NR`, missing `code` (`null`), 400 error paths.
- **Tests**: `Rscript -e "testthat::test_file('tests/testthat/test-api-table-download.R')"`
- **Acceptance criteria**: All tests in `test-api-table-download.R` pass
  (including real-data tests when `PIPTM_ARROW_ROOT` is set).

### 4. Update documentation (`R/table_flatten.R`, `man/`, `docs/api-contract.md`, `NEWS.md`)
- **Requirements**: R7
- **Files**: `R/table_flatten.R`, `man/flatten_table_response.Rd`, `man/dot-flatten_single_survey.Rd`, `docs/api-contract.md`, `NEWS.md`
- **Details**:
  - Update roxygen2 comments in `R/table_flatten.R` to describe the paired
    `<varname>_code` and `<varname>_label` columns for each active slot and run
    `devtools::document()` to regenerate `man/flatten_table_response.Rd` and
    `man/dot-flatten_single_survey.Rd`.
  - Update `docs/api-contract.md` under `POST /table/download` ("Exported table
    structure (Shape A)") to document that each active slot emits two adjacent
    columns: `<varname>_code` and `<varname>_label`, plus UTF-8 BOM on CSV.
  - Update `NEWS.md` to record that `flatten_table_response()` and
    `POST /table/download` now export `<varname>_code` and `<varname>_label`
    for each active covariate.
- **Test Scenarios**: documentation generation and consistency check.
- **Tests**: `Rscript -e "devtools::document()"` and full relevant test suite.
- **Acceptance criteria**: `man/` files, `docs/api-contract.md`, and `NEWS.md`
  accurately reflect the new column schema with no drift.

## Testing Strategy

- **Unit tests** (`tests/testthat/test-table-response.R`): directly exercise
  `flatten_table_response()` across 0, 1, 2, 3, and 4 active layout slots,
  multi-survey payloads, `code = null` (`"Unknown"`), unmatched codes, and
  column-name collisions.
- **Endpoint integration tests** (`tests/testthat/test-api-table-download.R`):
  exercise `POST /table/download` via Plumber router for CSV and RDS formats,
  verifying column order, types, `NR` preservation, UTF-8 BOM bytes, and real
  survey (`AGO_2018_IDREA_CON_ALL`) end-to-end `/table` -> `/table/download`
  output when `PIPTM_ARROW_ROOT` is configured.

## Documentation Checklist

- [x] `R/table_flatten.R` roxygen2 comments updated
- [x] `man/flatten_table_response.Rd` and `man/dot-flatten_single_survey.Rd` regenerated via `devtools::document()`
- [x] `docs/api-contract.md` updated for `<varname>_code` and `<varname>_label`
- [x] `NEWS.md` updated

## Risks & Mitigations

| Risk | Impact | Mitigation |
|------|--------|------------|
| Breaking schema change for downstream consumers expecting a single `<varname>` column in downloaded CSV/RDS | Medium — scripts referencing e.g. `df$hsize_group` must use `df$hsize_group_code` or `df$hsize_group_label` | Document clearly in `docs/api-contract.md` and `NEWS.md`; update all internal tests and fixtures |
| Missing category codes (`code: null` for `"Unknown"`) coerced to `"NULL"` or `0` | High — would corrupt category codes in analysis exports | Explicitly map `NULL`/empty/`NA` `code` to typed `NA` (`NA_integer_`, `NA_real_`, or `NA_character_`) and test against row 20 of `three_covariates_post_format.json` |
| Column-name collision between a measure or header column and generated `<varname>_code` / `<varname>_label` | Low — could silently overwrite a column in `cols_list` | Check both `active_varnames` and expanded `c(paste0(v, "_code"), paste0(v, "_label"))` against `header_cols` and `measures_vec` |

## Out of Scope

- Changing `analysis_var` or measure column names or adding `<analysis_var>_label` columns.
- Changing numeric precision of measure values or exposing unformatted numeric estimates alongside `"NR"`.
- Modifying `/table` or `/metadata` response structures.
- Adding variable-registry lookups to `POST /table/download`.

## Completion Contract

### Outcome

`flatten_table_response()` and `POST /table/download` (both CSV and RDS) export
every active covariate slot as a pair of adjacent columns — `<varname>_code` and
`<varname>_label` — in `superRows` -> `rows` -> `superColumns` -> `columns`
order, preserving the cell's actual category code (`NA` when `code` is `null`)
and descriptive label verbatim while keeping all header columns, UTF-8 BOM CSV
output, RDS output, and formatted measure strings (`"NR"`) unchanged.

### Verification Surface

| ID | Phase | Evidence Required | Command/Artifact | Required |
|----|-------|-------------------|------------------|----------|
| V1 | 1 | `flatten_table_response()` unit tests pass for 0, 1, 2, 3, and 4 active slots, multi-survey stacking, missing (`null`) / unmatched codes, and `<varname>_code` / `<varname>_label` collision rejection | `Rscript -e "testthat::test_file('tests/testthat/test-table-response.R')"` | yes |
| V2 | 2 | `POST /table/download` endpoint tests pass for CSV (including UTF-8 BOM + real Angola `hsize_group_code`/`hsize_group_label` when `PIPTM_ARROW_ROOT` is available) and RDS, `NR` preservation, and 400 error paths | `Rscript -e "testthat::test_file('tests/testthat/test-api-table-download.R')"` | yes |
| V3 | final | Updated roxygen docs (`man/flatten_table_response.Rd`, `man/dot-flatten_single_survey.Rd`), `docs/api-contract.md`, and `NEWS.md` match the `<varname>_code` + `<varname>_label` contract | `Rscript -e "devtools::document()"` + artifact inspection | yes |

### Constraints

| ID | Phase | Constraint | Check |
|----|-------|------------|-------|
| C1 | 1 | `flatten_table_response()` remains strictly stateless, registry-free, and Arrow-free; codes and labels come only from `cell[[slot]]$code` and `cell[[slot]]$label` | Code inspection + unit tests with synthetic/unregistered codes |
| C2 | 1 | Missing codes (`code: null` with `label: "Unknown"`) remain `NA` in `<varname>_code` and `"Unknown"` in `<varname>_label` — never substitute label into code or vice versa | Unit test on `three_covariates_post_format.json` row 20 (`educat4_code` is `NA`, `educat4_label` is `"Unknown"`) |
| C3 | 2 | Measure strings (`"4.50"`, `"NR"`, `NA_character_`), 6 leading header columns, and CSV UTF-8 BOM (`EF BB BF`) are preserved without regression | `test-api-table-download.R` assertions |

### Boundaries

- Allowed: `R/table_flatten.R`, `man/flatten_table_response.Rd`, `man/dot-flatten_single_survey.Rd`, `docs/api-contract.md`, `NEWS.md`, `tests/testthat/test-table-response.R`, `tests/testthat/test-api-table-download.R`.
- Out of scope: Changing `/table` response payload structure, changing `analysis_var` or measure column names, changing numeric precision of measures, modifying `/metadata` output, or adding registry lookups to `/table/download`.

### Iteration Policy

1. Follow `deviation-policy: ask` — pause and ask the user before deviating from the paired `<varname>_code` + `<varname>_label` column specification or file boundaries.
2. Up to 2 targeted fix attempts per step on functional test failures before escalating.

### Blocked-Stop Conditions

- Any required verification item (`V1`–`V3`) fails after allowed recovery attempts.
- A deviation from the column-naming or statelessness contract is required and user approval is not granted.
- Execution report or active-state record cannot be written.
