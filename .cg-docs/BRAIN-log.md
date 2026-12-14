# 🧠 Project Brain — Chronological Log

_Generated 2026-12-14 · 165 artifacts (newest first) + 39 roadmap features_

## undated

- **[2026-04-03-manifest-generation-version-partition-review](.cg-docs/reviews/2026-04-03-manifest-generation-version-partition-review.md)** · `review` · _—_ · `—`
  > **Review depth**: standard (+ auto-escalation: `load_data.R` matches `**/load*.R` → `@cg-data-quality` always include…
- **[2026-04-07-computation-engine-review](.cg-docs/reviews/2026-04-07-computation-engine-review.md)** · `review` · _—_ · `—`
  > **Review depth**: targeted (performance + correctness focus on `compute_poverty.R`) **Files reviewed**: `R/compute_po…
- **[2026-04-28-table-maker-approach-b-refactor-review](.cg-docs/reviews/2026-04-28-table-maker-approach-b-refactor-review.md)** · `review` · _—_ · `—`
  > **Review depth**: Thorough (from `compound-gpid.local.md`) **Files reviewed**: 10 (`R/compute_measures.R`, `R/table_m…
- **[2026-04-29-arrow-vs-collapse-benchmark-review](.cg-docs/reviews/2026-04-29-arrow-vs-collapse-benchmark-review.md)** · `review` · _—_ · `—`
  > **Review depth**: Standard (+ auto-escalated: statistical aggregation functions, >200 non-test lines) **Files reviewe…
- **[2026-05-11-api-service-plumber-v2-impl-review](.cg-docs/reviews/2026-05-11-api-service-plumber-v2-impl-review.md)** · `review` · _fixed_ · `—`
  > Reviewed against the completed implementation of `.cg-docs/plans/2026-05-11-api-service-plumber-v2.md` (all 5 steps).…
- **[2026-05-20-validate-parquet-wrapper-review](.cg-docs/reviews/2026-05-20-validate-parquet-wrapper-review.md)** · `review` · _—_ · `—`
  > **Review depth**: thorough **Files reviewed**: `R/compute_inequality.R`, `R/load_data.R`, `R/table_maker.R`, `R/schem…
- **[2026-05-20-validate-parquet-wrapper-review-2](.cg-docs/reviews/2026-05-20-validate-parquet-wrapper-review-2.md)** · `review` · _—_ · `—`
  > **Review depth**: thorough **Files reviewed**: `R/load_data.R`, `tests/testthat/test-load-data.R` **Findings**: 9 (P0…
- **[README](.cg-docs/brainstorms/2026-10-19-table-response-mocks/README.md)** · `brainstorm` · _—_ · `—`
  > Two complete, valid JSON responses in the **proposed** `/table` format. Source of truth for the design: `../2026-10-1…

## 2026-12-14

- **[CSV Unicode labels misinterpreted when opened in Excel](.cg-docs/solutions/bugs/2026-12-14-csv-utf8-bom-excel.md)** · `solution` · _—_ · `2026-12-14`
  > Household-size labels containing an en dash were reported to display as garbled characters when downloaded as CSV and…

## 2026-12-01

- **[Table generation fails with generic error when a legacy-schema survey \(STP_2000\) is combined with other surveys](.cg-docs/solutions/bugs/2026-12-01-legacy-schema-survey-breaks-multi-survey-table.md)** · `solution` · _—_ · `2026-12-01`
  > `GET /table` returned HTTP 422 with the generic message `"Something went wrong processing this request."` when the su…

## 2026-11-16

- **[2026-11-13-layout-slot-dependency-rule-verify-review](.cg-docs/reviews/2026-11-13-layout-slot-dependency-rule-verify-review.md)** · `review` · _—_ · `2026-11-16`
  > **Review mode**: light (verify) **Files reviewed**: 13 (changed files since prior review: R/errors.R, R/table_params.…
- **[Replace strict ordered-slot validation with parent-child dependency checks](.cg-docs/solutions/data-quality/2026-11-16-layout-slot-dependency-validation.md)** · `solution` · _—_ · `2026-11-16`
  > The `/table`, `/table/download`, and `/metadata` endpoints in {piptm} exposed four layout slots (`column`, `row`, `su…

## 2026-11-13

- **[2026-11-12-metadata-rework-and-table-maker-decoupling-review](.cg-docs/reviews/2026-11-12-metadata-rework-and-table-maker-decoupling-review.md)** · `review` · _—_ · `2026-11-13`
  > **Review mode**: standard **Files reviewed**: 18 **Findings**: 17 (P0: 0, P1: 1, P2: 6, P3: 10)
- **[2026-11-13-layout-slot-dependency-rule-review](.cg-docs/reviews/2026-11-13-layout-slot-dependency-rule-review.md)** · `review` · _—_ · `2026-11-13`
  > **Review mode**: standard **Files reviewed**: 12 **Findings**: 23 (P0: 0, P1: 1, P2: 12, P3: 10)
- **[Metadata direct-caller validation parity via shared table-params guardrails](.cg-docs/solutions/bugs/2026-11-13-metadata-direct-caller-validation-parity.md)** · `solution` · _—_ · `2026-11-13`
  > Metadata generation and compute generation accepted the same conceptual inputs (`pip_id`, slots, measures, `filter_ba…
- **[Relax layout-slot validation to parent-child dependency rule](.cg-docs/plans/2026-11-13-layout-slot-dependency-rule.md)** · `plan` · _completed_ · `2026-11-13`
  > Replace the strict "fill column -> row -> superColumn -> superRow with no gaps" validation rule for the `/table`, `/t…

## 2026-11-12

- **[Table Metadata Rework and Decoupling from table_maker\(\)](.cg-docs/brainstorms/2026-11-12-metadata-rework-and-table-maker-decoupling.md)** · `brainstorm` · _decided_ · `2026-11-12`
  > <!-- Valid status values: decided, in-progress, abandoned -->
- **[Table Metadata Rework and Decoupling from table_maker\(\)](.cg-docs/plans/2026-11-12-metadata-rework-and-table-maker-decoupling.md)** · `plan` · _completed_ · `2026-11-12`
  > Make `table_maker()` compute tables and nothing else, and make `GET|POST /metadata` a pure, fast (`< 5 ms`), zero-mic…

## 2026-11-11

- **[2026-11-11-remove-surveys-ui-dimensions-review](.cg-docs/reviews/2026-11-11-remove-surveys-ui-dimensions-review.md)** · `review` · _—_ · `2026-11-11`
  > **Review mode**: light **Files reviewed**: 4 (`R/manifest.R`, `man/piptm_surveys_ui.Rd`, `inst/plumber/plumber.R`, `t…
- **[2026-11-11-remove-surveys-ui-dimensions-verify-review](.cg-docs/reviews/2026-11-11-remove-surveys-ui-dimensions-verify-review.md)** · `review` · _—_ · `2026-11-11`
  > **Review mode**: light **Files reviewed**: 5 (`R/manifest.R`, `inst/plumber/plumber.R`, `man/piptm_surveys_ui.Rd`, `t…
- **[2026-11-11-remove-surveys-ui-dimensions-verify-review-2](.cg-docs/reviews/2026-11-11-remove-surveys-ui-dimensions-verify-review-2.md)** · `review` · _—_ · `2026-11-11`
  > **Review mode**: light **Files reviewed**: 7 (`R/manifest.R`, `inst/plumber/plumber.R`, `man/piptm_surveys_ui.Rd`, `d…
- **[2026-11-11-rename-description-to-metadata-review](.cg-docs/reviews/2026-11-11-rename-description-to-metadata-review.md)** · `review` · _—_ · `2026-11-11`
  > **Review mode**: architecture (explicit user mode; mandatory emphasis on `@cg-architecture`, `@cg-performance`, `@cg-…
- **[Remove Unused dimensions Field from surveys-ui Endpoint](.cg-docs/plans/2026-11-11-remove-surveys-ui-dimensions.md)** · `plan` · _completed_ · `2026-11-11`
  > Remove the unused `dimensions` field (and the unused variable registry lookup) from `piptm_surveys_ui()` and the `GET…
- **[Rename POST /description to POST /metadata](.cg-docs/plans/2026-11-11-rename-description-to-metadata.md)** · `plan` · _completed_ · `2026-11-11`
  > Rename the public Plumber route `POST /description` to `POST /metadata` and update every live dependent (router maps,…

## 2026-11-10

- **[Overhaul Swagger/OpenAPI Documentation for All Plumber Endpoints](.cg-docs/plans/2026-11-10-swagger-api-documentation.md)** · `plan` · _completed_ · `2026-11-10`
  > Rewrite and enrich the OpenAPI/Swagger documentation generated by `inst/plumber/plumber.R` so that Swagger UI (`/__do…

## 2026-11-09

- **[2026-11-08-user-facing-api-error-messages-verify-review](.cg-docs/reviews/2026-11-08-user-facing-api-error-messages-verify-review.md)** · `review` · _—_ · `2026-11-09`
  > **Review mode**: light (forced by `mode:verify`) **Files reviewed**: 13 (changed in `eb912d7..4168044`) **Findings**:…
- **[2026-11-08-user-facing-api-error-messages-verify-review-2](.cg-docs/reviews/2026-11-08-user-facing-api-error-messages-verify-review-2.md)** · `review` · _—_ · `2026-11-09`
  > **Review mode**: light (forced by `mode:verify`) **Files reviewed**: 6 (changed in `4168044..115431a`) **Findings**: …
- **[2026-11-09-cell-definition-all-cells-breakdown-revised-review](.cg-docs/reviews/2026-11-09-cell-definition-all-cells-breakdown-revised-review.md)** · `review` · _—_ · `2026-11-09`
  > **Review mode**: light **Files reviewed**: 5 (`R/cell_explanation.R`, `tests/testthat/test-cell-explanation.R`, `test…
- **[2026-11-09-cell-definition-all-cells-breakdown-revised-verify-review](.cg-docs/reviews/2026-11-09-cell-definition-all-cells-breakdown-revised-verify-review.md)** · `review` · _—_ · `2026-11-09`
  > **Review mode**: light (mode:verify) **Parent review**: `.cg-docs/reviews/2026-11-09-cell-definition-all-cells-breakd…
- **[2026-11-09-covariate-exclusion-error-wording-review](.cg-docs/reviews/2026-11-09-covariate-exclusion-error-wording-review.md)** · `review` · _—_ · `2026-11-09`
  > **Review mode**: standard **Files reviewed**: 5 (`R/errors.R`, `R/table_maker.R`, `docs/api-contract.md`, `tests/test…
- **[Adaptive cell enumeration and per-slot category breakdown in GET /cell-definition](.cg-docs/brainstorms/2026-11-09-cell-definition-all-cells-breakdown.md)** · `brainstorm` · _decided_ · `2026-11-09`
  > <!-- Valid status values: decided, in-progress, abandoned -->
- **[Adaptive cell enumeration and per-slot category breakdown in GET /cell-definition](.cg-docs/plans/2026-11-09-cell-definition-all-cells-breakdown.md)** · `plan` · _active_ · `2026-11-09`
  > Make `what_a_cell_is` in `GET /cell-definition` explain the whole table rather than only the first cell, without UI b…
- **[Adaptive cell enumeration and per-slot category breakdown in GET /cell-definition \(revised\)](.cg-docs/plans/2026-11-09-cell-definition-all-cells-breakdown-revised.md)** · `plan` · _completed_ · `2026-11-09`
  > Make `what_a_cell_is` in `GET /cell-definition` explain the whole table rather than only the first cell, without UI b…
- **[Bounded adaptive prose enumeration: factorizing multi-dimensional grid explanations into bounded UI contracts](.cg-docs/solutions/testing-patterns/2026-11-09-bounded-adaptive-prose-enumeration.md)** · `solution` · _—_ · `2026-11-09`
  > When generating natural-language explanations of user-configured multi-dimensional tables (e.g. `GET /cell-definition…
- **[Name Specific Covariates in Table Exclusion Error Messages](.cg-docs/plans/2026-11-09-covariate-exclusion-error-wording.md)** · `plan` · _completed_ · `2026-11-09`
  > Replace the two generic, jargon-mixing `user_message` strings in `table_maker()`'s dimension-exclusion paths with mes…

## 2026-11-08

- **[2026-11-08-user-facing-api-error-messages-review](.cg-docs/reviews/2026-11-08-user-facing-api-error-messages-review.md)** · `review` · _—_ · `2026-11-08`
  > **Review mode**: architecture **Files reviewed**: 21 **Findings**: 14 (P0: 0, P1: 2, P2: 8, P3: 4)
- **[User-Facing API Error Messages](.cg-docs/brainstorms/2026-11-08-user-facing-api-error-messages.md)** · `brainstorm` · _decided_ · `2026-11-08`
  > <!-- Valid status values: decided, in-progress, abandoned -->
- **[User-Facing API Error Messages](.cg-docs/plans/2026-11-08-user-facing-api-error-messages.md)** · `plan` · _completed_ · `2026-11-08`
  > Prevent raw developer-facing `cli::cli_abort()` strings (containing `pip_id`, `manifest`, `triplet`, glue/cli markup,…

## 2026-11-04

- **[2026-11-04-cell-definition-get-only-review](.cg-docs/reviews/2026-11-04-cell-definition-get-only-review.md)** · `review` · _—_ · `2026-11-04`
  > **Review mode**: standard **Files reviewed**: 8 (`inst/plumber/plumber.R`, `inst/plumber/helpers.R`, `R/cell_explanat…
- **[2026-11-04-cell-definition-get-only-verify-review](.cg-docs/reviews/2026-11-04-cell-definition-get-only-verify-review.md)** · `review` · _—_ · `2026-11-04`
  > **Review mode**: light (mode:verify) **Files reviewed**: 9 (`R/cell_explanation.R`, `inst/plumber/helpers.R`, `inst/p…
- **[Advisory-item deferral: delegating request-body builder architecture to platform layer](.cg-docs/solutions/bugs/2026-11-04-advisory-deferral-request-builder-architecture.md)** · `solution` · _—_ · `2026-11-04`
  > During GET-only migration of `/cell-definition`, the standard review flagged [P3.7], an advisory finding: > `validate…
- **[Query-parameter endpoint migration: testing and validator hardening for GET routes](.cg-docs/solutions/testing-patterns/2026-11-04-query-parameter-endpoint-migration-testing.md)** · `solution` · _—_ · `2026-11-04`
  > Migrating a plumber endpoint from `POST /cell-definition` (JSON-body request) to `GET /cell-definition` (query-parame…
- **[Remove Obsolete Session Survey API Endpoints and Documentation](.cg-docs/plans/2026-11-04-remove-session-surveys-endpoints-corrected.md)** · `plan` · _completed_ · `2026-11-04`
  > Remove the obsolete `POST /session/surveys` and `GET /session/<id>/surveys` endpoints from the `piptm` Plumber API, p…
- **[Remove Obsolete Session Survey API Endpoints and Documentation](.cg-docs/plans/2026-11-04-remove-session-surveys-endpoints.md)** · `plan` · _active_ · `2026-11-04`
  > Remove the obsolete `POST /session/surveys` and `GET /session/<id>/surveys` endpoints from the `piptm` Plumber API, p…
- **[Replace POST /cell-definition with GET /cell-definition](.cg-docs/plans/2026-11-04-cell-definition-get-only.md)** · `plan` · _completed_ · `2026-11-04`
  > Replace the existing `POST /cell-definition` route with a `GET /cell-definition` route that accepts the same Page 2 c…

## 2026-11-03

- **[2026-11-02-page2-cell-definition-endpoint-review](.cg-docs/reviews/2026-11-02-page2-cell-definition-endpoint-review.md)** · `review` · _—_ · `2026-11-03`
  > **Review mode**: architecture **Files reviewed**: 14 **Findings**: 15 (P0: 0, P1: 5, P2: 6, P3: 4)
- **[2026-11-02-page2-cell-definition-endpoint-verify-review](.cg-docs/reviews/2026-11-02-page2-cell-definition-endpoint-verify-review.md)** · `review` · _—_ · `2026-11-03`
  > **Review mode**: verify (light, `@cg-code-quality` + `@cg-testing` only) **Files reviewed**: 7 (`R/cell_explanation.R…
- **[2026-11-02-page2-cell-definition-endpoint-verify-review-2](.cg-docs/reviews/2026-11-02-page2-cell-definition-endpoint-verify-review-2.md)** · `review` · _—_ · `2026-11-03`
  > **Review mode**: verify (light, `@cg-code-quality` + `@cg-testing`) **Files reviewed**: 8 **Findings**: 2 (P0: 0, P1:…

## 2026-11-02

- **[Page 2 cell definition endpoint \(POST /cell-definition\)](.cg-docs/plans/2026-11-02-page2-cell-definition-endpoint.md)** · `plan` · _completed_ · `2026-11-02`
  > Implement a result-free Page 2 cell explanation feature consisting of a dedicated curated prose specification (`inst/…
- **[Page 2 cell definition endpoint, and phasing of the metadata rework](.cg-docs/brainstorms/2026-11-02-page2-cell-definition-endpoint.md)** · `brainstorm` · _decided_ · `2026-11-02`
  > <!-- Valid status values: decided, in-progress, abandoned -->

## 2026-10-26

- **[/table response format: layout + observed cells\[\] \(Approach C\)](.cg-docs/plans/2026-10-26-table-layout-cells-response-format.md)** · `plan` · _completed_ · `2026-10-26`
  > Reshape the `/table` response (with `include_metadata` off) from flat long-format rows into **Approach C**: `data[]` …
- **[/table/download Approach C stateless flattening \(Shape A\)](.cg-docs/plans/2026-10-26-table-download-approach-c-flattening.md)** · `plan` · _completed_ · `2026-10-26`
  > Update `POST /table/download` so it accepts the **Approach C** `data[]` payload returned by `/table` (per-survey obje…
- **[/table/download input & output shape under Approach C](.cg-docs/brainstorms/2026-10-26-table-download-approach-c-flattening.md)** · `brainstorm` · _decided_ · `2026-10-26`
  > `/table/download` (`inst/plumber/plumber.R:247-343`) is a stateless `POST` endpoint that converts an already-computed…
- **[2026-10-26-table-download-approach-c-flattening-review](.cg-docs/reviews/2026-10-26-table-download-approach-c-flattening-review.md)** · `review` · _—_ · `2026-10-26`
  > **Review mode**: architecture (explicit; mandatory emphasis on `@cg-architecture` and `@cg-performance`) **Scope**: `…
- **[2026-10-26-table-layout-cells-response-format-review](.cg-docs/reviews/2026-10-26-table-layout-cells-response-format-review.md)** · `review` · _—_ · `2026-10-26`
  > **Review mode**: architecture (explicit) **Files reviewed**: `R/table_response.R` (new), `R/registry.R`, `inst/plumbe…
- **[data.table by= silently uses names\(\), not values\(\), of a named character vector](.cg-docs/solutions/bugs/2026-10-26-data-table-by-named-vector-silent-bug.md)** · `solution` · _—_ · `2026-10-26`
  > While optimizing `serialize_table_response()` in `R/table_response.R` (piptm) to replace an O(n_cells × nrow) per-cel…
- **[POST /table/download Approach C flattening and boundary validation](.cg-docs/solutions/bugs/2026-10-26-table-download-approach-c-hardening.md)** · `solution` · _—_ · `2026-10-26`
  > The `/table` endpoint changed from flat rows to Approach C payloads: each survey contains header metadata, a four-slo…

## 2026-10-23

- **[2026-10-22-table-explicit-slot-parameters-revised-review](.cg-docs/reviews/2026-10-22-table-explicit-slot-parameters-revised-review.md)** · `review` · _—_ · `2026-10-23`
  > **Review mode**: standard **Files reviewed**: 8 (`inst/plumber/plumber.R`, `inst/plumber/helpers.R`, `docs/api-contra…
- **[2026-10-22-table-explicit-slot-parameters-revised-verify-review](.cg-docs/reviews/2026-10-22-table-explicit-slot-parameters-revised-verify-review.md)** · `review` · _—_ · `2026-10-23`
  > **Review mode**: light (`mode:verify`) **Files reviewed**: committed implementation diff `HEAD^..HEAD`, focused on AP…
- **[2026-10-22-table-explicit-slot-parameters-revised-verify-review-2](.cg-docs/reviews/2026-10-22-table-explicit-slot-parameters-revised-verify-review-2.md)** · `review` · _—_ · `2026-10-23`
  > **Review mode**: light (`mode:verify`) **Files reviewed**: current working-tree object-slot fix in `inst/plumber/help…
- **[2026-10-22-table-explicit-slot-parameters-revised-verify-review-3](.cg-docs/reviews/2026-10-22-table-explicit-slot-parameters-revised-verify-review-3.md)** · `review` · _—_ · `2026-10-23`
  > **Review mode**: light (`mode:verify`) **Files reviewed**: current uncommitted working-tree diff (parent commit `83ac…

## 2026-10-22

- **[/table explicit slot parameters replacing ordered by](.cg-docs/plans/2026-10-22-table-explicit-slot-parameters.md)** · `plan` · _active_ · `2026-10-22`
  > Replace the single repeatable `by` parameter on `/table` with four explicit, named slot parameters - `column`, `row`,…
- **[/table explicit slot parameters replacing ordered by \(revised\)](.cg-docs/plans/2026-10-22-table-explicit-slot-parameters-revised.md)** · `plan` · _completed_ · `2026-10-22`
  > Replace the repeatable `by` parameter on `/table` with four named slot parameters — `column`, `row`, `superColumn`, `…
- **[/table request contract: explicit slot parameters replacing ordered by](.cg-docs/brainstorms/2026-10-22-table-endpoint-explicit-slot-parameters.md)** · `brainstorm` · _decided_ · `2026-10-22`
  > <!-- Valid status values: decided, in-progress, abandoned -->
- **[/table/download silently corrupts data when a sibling endpoint's output format changes](.cg-docs/solutions/bugs/2026-10-22-table-download-format-contract-leakage.md)** · `solution` · _—_ · `2026-10-22`
  > While implementing cell-level `NR` masking and API value formatting for `table_maker()`/`format_table_output()` (plan…
- **[2026-10-20-pop-share-nr-masking-review](.cg-docs/reviews/2026-10-20-pop-share-nr-masking-review.md)** · `review` · _—_ · `2026-10-22`
  > **Review mode**: data-risk **Scope**: diff `e6eae4b..HEAD` (branch `new_pop_threshold`), implementing `.cg-docs/plans…
- **[2026-10-20-pop-share-nr-masking-verify-review](.cg-docs/reviews/2026-10-20-pop-share-nr-masking-verify-review.md)** · `review` · _—_ · `2026-10-22`
  > **Review mode**: verify (light, following fix-triage) **Parent review**: `.cg-docs/reviews/2026-10-20-pop-share-nr-ma…
- **[2026-10-20-pop-share-nr-masking-verify-review-2](.cg-docs/reviews/2026-10-20-pop-share-nr-masking-verify-review-2.md)** · `review` · _—_ · `2026-10-22`
  > **Review mode**: verify (light, following fix-triage — second pass, covering the P1 and P2 fix-triage rounds cumulati…
- **[2026-10-20-pop-share-nr-masking-verify-review-3](.cg-docs/reviews/2026-10-20-pop-share-nr-masking-verify-review-3.md)** · `review` · _—_ · `2026-10-22`
  > **Review mode**: verify (light, following fix-triage — third pass, covering the full cumulative P1/P2/P3 fix-triage d…

## 2026-10-20

- **[Population share threshold: NR cell masking and API value formatting](.cg-docs/brainstorms/2026-10-20-pop-share-nr-masking.md)** · `brainstorm` · _decided_ · `2026-10-20`
  > <!-- Valid status values: decided, in-progress, abandoned -->
- **[Population share threshold: NR masking and API value formatting](.cg-docs/plans/2026-10-20-pop-share-nr-masking.md)** · `plan` · _completed_ · `2026-10-20`
  > Replace row-dropping suppression in `table_maker()` with cell-level NR masking at a 0.1% default threshold, remove th…

## 2026-10-19

- **[/table response format: layout slot assignment for the UI](.cg-docs/brainstorms/2026-10-19-table-endpoint-layout-slot-response-format.md)** · `brainstorm` · _decided_ · `2026-10-19`
  > <!-- Valid status values: decided, in-progress, abandoned -->

## 2026-10-16

- **[2026-09-14-shares-cell-definition-structured-table-review](.cg-docs/reviews/2026-09-14-shares-cell-definition-structured-table-review.md)** · `review` · _—_ · `2026-10-16`
  > **Review mode**: light **Files reviewed**: 3 **Findings**: 5 (P0: 0, P1: 0, P2: 4, P3: 1)
- **[POST /table/download malformed JSON 500s and size-guard bypass](.cg-docs/solutions/bugs/2026-10-16-table-download-parser-and-size-guard.md)** · `solution` · _—_ · `2026-10-16`
  > A new binary download endpoint (`POST /table/download`) was added to convert already-computed `/table` rows into CSV …
- **[POST /table/download: serializer-induced duplicate Content-Type and Swagger body-as-query-param](.cg-docs/solutions/bugs/2026-10-16-table-download-serializer-and-swagger-body.md)** · `solution` · _—_ · `2026-10-16`
  > While manually verifying `POST /table/download` against a live, running API (not just `pr$call()` unit tests), two de…

## 2026-10-13

- **[hsize_group/age_group filter metadata crash from stale inline category codes shadowing recode_spec mapping](.cg-docs/solutions/bugs/2026-10-13-hsize-group-filter-category-codes.md)** · `solution` · _—_ · `2026-10-13`
  > `GET /table` with `filter_base={"hsize_group":[2]}` and `include_metadata=true` returned correct data rows but failed…
- **[Registry build abort on factor + quantile_from_continuous \(wquintile\)](.cg-docs/solutions/bugs/2026-10-13-quantile-from-continuous-registry-mapping.md)** · `solution` · _—_ · `2026-10-13`
  > `build_variable_registry()` aborted during registry generation for release `20260401_TEST` with:

## 2026-09-29

- **[2026-09-29-review](.cg-docs/reviews/2026-09-29-review.md)** · `review` · _—_ · `2026-09-29`
  > **Review mode**: light **Files reviewed**: 2 **Findings**: 5 (P0: 0, P1: 0, P2: 2, P3: 3)

## 2026-09-14

- **[2026-09-08-description-html-renderer-and-wording-verify-review](.cg-docs/reviews/2026-09-08-description-html-renderer-and-wording-verify-review.md)** · `review` · _—_ · `2026-09-14`
  > **Review mode**: verify (light depth, forced per `mode:verify`) **Files reviewed**: 7 uncommitted working-tree change…
- **[Add category labels to layout dimensions in description](.cg-docs/plans/2026-09-14-layout-category-labels.md)** · `plan` · _completed_ · `2026-09-14`
  > **Outcome**: The description endpoint's layout section shows both the count and the category labels for each "by" dim…
- **[ANSI escape codes leak into /description endpoint warning text](.cg-docs/solutions/bugs/2026-09-14-ansi-escape-codes-in-description-warnings.md)** · `solution` · _—_ · `2026-09-14`
  > When a `table_maker()` call triggers cell suppression (`pop_share_threshold`), the resulting warning surfaced in the …
- **[Rework plain-meaning wording for share measures](.cg-docs/plans/2026-09-14-rework-plain-meaning-wording-shares.md)** · `plan` · _completed_ · `2026-09-14`
  > Replace the abstract "this cell" / "total weighted survey population" plain-meaning templates for the three share mea…
- **[Structured Cell Definition table for share measures](.cg-docs/brainstorms/2026-09-14-shares-cell-definition-structured-table.md)** · `brainstorm` · _decided_ · `2026-09-14`
  > <!-- Valid status values: decided, in-progress, abandoned -->
- **[Structured Cell Definition table for share measures](.cg-docs/plans/2026-09-14-shares-cell-definition-structured-table.md)** · `plan` · _active_ · `2026-09-14`
  > Replace the ambiguous, near-identical prose sentences generated for the three share measures (`pop_share`, `target_wi…
- **[Structured Cell Definition table for share measures \(revised\)](.cg-docs/plans/2026-09-14-shares-cell-definition-structured-table-revised.md)** · `plan` · _completed_ · `2026-09-14`
  > Replace ambiguous prose for `pop_share`, `target_within_group_share`, and `target_survey_share` in the `/description`…

## 2026-09-10

- **[2026-09-08-description-html-renderer-and-wording-review](.cg-docs/reviews/2026-09-08-description-html-renderer-and-wording-review.md)** · `review` · _—_ · `2026-09-10`
  > **Review mode**: standard (explicit user request; diff also matches the `architecture-risk` auto-routing trigger — ne…

## 2026-09-08

- **[HTML Description Renderer + Wording Quality Improvements](.cg-docs/brainstorms/2026-09-08-description-html-renderer-and-wording.md)** · `brainstorm` · _decided_ · `2026-09-08`
  > <!-- Valid status values: decided, in-progress, abandoned -->
- **[HTML Description Renderer + Wording Quality Improvements](.cg-docs/plans/2026-09-08-description-html-renderer-and-wording.md)** · `plan` · _completed_ · `2026-09-08`
  > Add an HTML rendering option to the `/description` endpoint (inline styles only, all dynamic content escaped), select…

## 2026-08-31

- **[2026-08-31-api-contract-openapi-review](.cg-docs/reviews/2026-08-31-api-contract-openapi-review.md)** · `review` · _—_ · `2026-08-31`
  > **Review mode**: light **Files reviewed**: 4 **Findings**: 10 (P0: 0, P1: 0, P2: 6, P3: 4) + 7 advisory
- **[API Contract — Markdown with OpenAPI-Style Schemas](.cg-docs/plans/2026-08-31-api-contract-openapi.md)** · `plan` · _completed_ · `2026-08-31`
  > Create a single Markdown file (`docs/api-contract.md`) documenting all 15 Table Maker API endpoints with OpenAPI-styl…
- **[Swagger incorrectly exposes req as query parameter in POST /description](.cg-docs/solutions/bugs/2026-08-31-swagger-req-parameter-exposed.md)** · `solution` · _—_ · `2026-08-31`
  > The POST /description endpoint appeared in Swagger UI with an incorrect interface:
- **[Table Maker API Contract — Markdown with OpenAPI-Style Schemas](.cg-docs/brainstorms/2026-08-31-api-contract-openapi.md)** · `brainstorm` · _decided_ · `2026-08-31`
  > The Table Maker API (`piptm`) has 14+ Plumber endpoints implemented in `inst/plumber/plumber.R`. A separate UI/IT tea…

## 2026-08-27

- **[2026-08-27-phase5-standard-verify-review](.cg-docs/reviews/2026-08-27-phase5-standard-verify-review.md)** · `review` · _—_ · `2026-08-27`
  > **Verification mode**: Light-depth review following fix-triage of P0/P1 findings from `2026-08-27-phase5-standard-rev…
- **[2026-08-27-phase5-standard-verify-review-2](.cg-docs/reviews/2026-08-27-phase5-standard-verify-review-2.md)** · `review` · _—_ · `2026-08-27`
  > **Verification mode**: Second verify pass following test coverage additions to address gaps from first verification r…
- **[JSON Round-Trip Defensive Coding: Schema Validation + Test Coverage Strategy](.cg-docs/solutions/data-quality/2026-08-27-json-roundtrip-defensive-coding.md)** · `solution` · _—_ · `2026-08-27`
  > An API endpoint accepting `description_metadata` from JSON crashed with malformed inputs because: 1. Code assumed `da…
- **[Phase 5 Standard Code Review — /description Endpoint API Integration](.cg-docs/reviews/2026-08-27-phase5-standard-review.md)** · `review` · _active_ · `2026-08-27`
  > Comprehensive standard review of Phase 5 (API Integration) implementation for the `/description` endpoint. Review con…

## 2026-08-26

- **[/description Endpoint Design Stress Test](.cg-docs/brainstorms/2026-08-26-description-endpoint-stress-test.md)** · `brainstorm` · _decided_ · `2026-08-26`
  > The user attached a comprehensive technical specification for a new `/description` endpoint that generates factual, d…
- **[/description Endpoint — Dynamic Table Description Generation](.cg-docs/plans/2026-08-26-description-endpoint-implementation.md)** · `plan` · _completed_ · `2026-08-26`
  > Implement a `/description` endpoint that generates factual, dynamically constructed natural-language descriptions of …
- **[2026-08-26-description-endpoint-implementation-review](.cg-docs/reviews/2026-08-26-description-endpoint-implementation-review.md)** · `review` · _—_ · `2026-08-26`
  > **Review mode**: standard **Files reviewed**: 8 files (R/description_builder.R, R/table_maker.R, 6 test files) **Find…

## 2026-07-31

- **[API Deployment Documentation](.cg-docs/brainstorms/2026-07-31-api-deployment-documentation.md)** · `brainstorm` · _decided_ · `2026-07-31`
  > Currently, deployment knowledge for the Table Maker API exists only in one person's head. The team needs this documen…
- **[Implement survey-specific variable filtering endpoints](.cg-docs/plans/2026-07-31-survey-specific-variable-filtering.md)** · `plan` · _active_ · `2026-07-31`
  > Update API endpoints so Step 2 UI can pass selected `pip_id` values and receive only variables available across all s…
- **[README API deployment documentation](.cg-docs/plans/2026-07-31-api-deployment-readme.md)** · `plan` · _completed_ · `2026-07-31`
  > - Document API deployment workflow for PIP team in `README.md`. - Cover the 3 deployment pipelines and DEV/QA/PROD en…
- **[Session Storage Endpoints for Survey Selection Persistence](.cg-docs/brainstorms/2026-07-31-session-storage-endpoints.md)** · `brainstorm` · _decided_ · `2026-07-31`
  > UI team requested endpoints to "store pip_ids" to support crash recovery / page refresh resilience. If a user is in S…
- **[Survey-Specific Variable Filtering for Step 2](.cg-docs/brainstorms/2026-07-31-survey-specific-variable-filtering.md)** · `brainstorm` · _decided_ · `2026-07-31`
  > The ITS UI development team requested a way to persist survey selections from Step 1 (survey grid) so that if Step 2 …

## 2026-07-24

- **[Sync testthat suite to current exported functions](.cg-docs/plans/2026-07-24-exported-functions-test-sync.md)** · `plan` · _active_ · `2026-07-24`
  > Bring `tests/testthat` in sync with the current implementation in `R/` for exported functions, treating current funct…

## 2026-07-02

- **[Pop-share threshold as always-active suppression guard](.cg-docs/brainstorms/2026-07-02-pop-share-threshold-always-active.md)** · `brainstorm` · _decided_ · `2026-07-02`
  > Follow-up to `2026-06-01-pop-share-threshold-suppression.md`.  That brainstorm implemented `pop_share_threshold` as a…

## 2026-07-01

- **[Table Endpoint & Computation Layer Refactor — Multi-Analysis-Variable Support](.cg-docs/plans/2026-07-01-table-endpoint-computation-refactor.md)** · `plan` · _completed_ · `2026-07-01`
  > Refactor the piptm computation engine and Plumber API to support multiple analysis variables (not just welfare) while…

## 2026-06-30

- **[Table Maker sample-base filtering \(filter_base\) in loading path](.cg-docs/plans/2026-06-30-table-maker-filter-base-loading-path.md)** · `plan` · _active_ · `2026-06-30`
  > Add a `filter_base` feature that restricts the sample entering computation by filtering microdata in the loading path…

## 2026-06-23

- **[Stage 1: Surveys UI endpoint](.cg-docs/plans/2026-06-23-stage1-surveys-ui.md)** · `plan` · _active_ · `2026-06-23`
  > - Use `piptm_manifest()` and variable registry to assemble UI rows.
- **[Variable Registry — Build, Load, and API Metadata Endpoints](.cg-docs/plans/2026-06-23-variable-registry.md)** · `plan` · _completed_ · `2026-06-23`
  > Implement a release-specific variable registry that acts as the single source of truth for all variable-level metadat…

## 2026-06-12

- **[Replace pip_measures\(\) with pip_tablemaker_measures\(\) and update /measures endpoint](.cg-docs/plans/2026-06-12-replace-pip-measures-with-tablemaker-measures.md)** · `plan` · _completed_ · `2026-06-12`
  > Remove `pip_measures()` and replace it with `pip_tablemaker_measures()` — a richer, static catalogue of analysis vari…

## 2026-06-11

- **[Arrow schema expansion: all 5 propagation points must be updated together](.cg-docs/solutions/data-quality/2026-06-11-arrow-schema-expansion-propagation-pattern.md)** · `solution` · _—_ · `2026-06-11`
  > When new optional columns are added to the PIP Arrow schema (e.g. household size, infrastructure indicators, labour v…
- **[Expand Allowed Column Set in PIP Arrow Pipeline](.cg-docs/plans/2026-06-11-expand-allowed-column-set.md)** · `plan` · _completed_ · `2026-06-11`
  > Add 18 new socioeconomic indicator columns (all `int32`, no extra standardisation required) to the canonical Arrow sc…

## 2026-06-01

- **[Add obs_share and pop_share measures](.cg-docs/plans/2026-06-01-cell-share-measures.md)** · `plan` · _completed_ · `2026-06-01`
  > Based on brainstorm: `.cg-docs/brainstorms/2026-06-01-cell-share-measures.md`
- **[Adding new measures to the computation engine via the registry pattern](.cg-docs/solutions/testing-patterns/2026-06-01-adding-measures-registry-pattern.md)** · `solution` · _—_ · `2026-06-01`
  > Need to extend the computation engine with new measures (`obs_share`, `pop_share`) without breaking existing consumer…
- **[Cell observation share and population share measures](.cg-docs/brainstorms/2026-06-01-cell-share-measures.md)** · `brainstorm` · _decided_ · `2026-06-01`
  > Need to add two new measures to the computation engine: - `obs_share` — proportion of total survey observations in ea…
- **[Pop share threshold suppression](.cg-docs/plans/2026-06-01-pop-share-threshold-suppression.md)** · `plan` · _active_ · `2026-06-01`
  > Based on brainstorm: `.cg-docs/brainstorms/2026-06-01-pop-share-threshold-suppression.md`
- **[Pop share threshold suppression for small cells](.cg-docs/brainstorms/2026-06-01-pop-share-threshold-suppression.md)** · `brainstorm` · _decided_ · `2026-06-01`
  > After adding `pop_share` and `obs_share` measures, we need a configurable suppression rule: if a cell's population sh…

## 2026-05-29

- **[Dimension filter: skip partial-match surveys](.cg-docs/plans/2026-05-29-dimension-filter-skip-partial-surveys.md)** · `plan` · _completed_ · `2026-05-29`
  > Change `table_maker()` so that surveys missing *any* requested breakdown dimension are skipped entirely (not loaded),…
- **[Refactor PPP handling: default to 2021, skip surveys missing welfare column](.cg-docs/plans/2026-05-29-ppp-default-refactor.md)** · `plan` · _completed_ · `2026-05-29`
  > Remove the `ppp_sort` inference/fallback mechanism from both `load_survey_microdata()` and `load_surveys()`. Default …

## 2026-05-28

- **[Remove legacy schema from load_surveys\(\)](.cg-docs/plans/2026-05-28-remove-legacy-schema-load-surveys.md)** · `plan` · _completed_ · `2026-05-28`
  > Refactor `load_surveys()` to assume all entries carry `welfare_vars` (new schema only). Remove all backward-compatibi…

## 2026-05-26

- **[2026-05-26-api-ppp-param-review](.cg-docs/reviews/2026-05-26-api-ppp-param-review.md)** · `review` · _—_ · `2026-05-26`
  > **Review depth**: thorough **Files reviewed**: 4 (`inst/plumber/helpers.R`, `inst/plumber/plumber.R`, `tests/testthat…

## 2026-05-25

- **[2026-05-20-validate-parquet-wrapper-verify-review](.cg-docs/reviews/2026-05-20-validate-parquet-wrapper-verify-review.md)** · `review` · _—_ · `2026-05-25`
  > **Review depth**: light (verify mode) **Files reviewed**: `R/load_data.R`, `tests/testthat/test-load-data.R` **Findin…

## 2026-05-21

- **[Arrow open_dataset on multiple Parquet files silently breaks within-survey welfare sort](.cg-docs/solutions/data-quality/2026-05-21-arrow-multifile-partition-sort-violation.md)** · `solution` · _—_ · `2026-05-21`
  > The `{piptm}` pipeline relies on a **pre-sort contract**: welfare values in each survey's microdata are sorted ascend…
- **[collapse::fsum/fcumsum silently drops NA rows, biasing weighted statistics](.cg-docs/solutions/data-quality/2026-05-21-collapse-silent-na-drop-in-statistics.md)** · `solution` · _—_ · `2026-05-21`
  > `compute_inequality()` calls `collapse::fsum()`, `collapse::fcumsum()`, and `collapse::fmean()` on `welfare` and `wei…
- **[Column Pruning in load_surveys\(\): Implementation Pattern](.cg-docs/solutions/performance-issues/2026-05-21-load-surveys-column-pruning-implementation.md)** · `solution` · _—_ · `2026-05-21`
  > `load_surveys()` always called `open_dataset() |> collect()` without any `select()`, loading all 14 schema columns in…
- **[Remove redundant welfare sort in compute_inequality\(\)](.cg-docs/brainstorms/2026-05-21-remove-redundant-welfare-sort.md)** · `brainstorm` · _decided_ · `2026-05-21`
  > `compute_inequality()` sorts data by welfare within each group before computing Gini. However, the upstream data pipe…
- **[Testing pre-sort contracts: verify the contract is required, not just that it holds](.cg-docs/solutions/testing-patterns/2026-05-21-testing-pre-sort-contracts.md)** · `solution` · _—_ · `2026-05-21`
  > `compute_inequality()` was refactored to remove its internal `setorder()` call, relying instead on a documented pre-s…

## 2026-05-20

- **[Column pruning in load_surveys\(\) for table_maker performance](.cg-docs/brainstorms/2026-05-20-load-surveys-column-pruning.md)** · `brainstorm` · _decided_ · `2026-05-20`
  > Benchmarking (50-iteration resample, 15 surveys over UNC share) showed that loading only the 6 needed columns instead…
- **[Column pruning in load_surveys\(\) for table_maker performance](.cg-docs/plans/2026-05-20-load-surveys-column-pruning.md)** · `plan` · _completed_ · `2026-05-20`
  > Benchmarking showed loading only needed columns instead of all 14 gives a 68% I/O improvement (1.658s → 0.524s) over …
- **[validate_parquet\(\) unified wrapper](.cg-docs/plans/2026-05-20-validate-parquet-wrapper.md)** · `plan` · _completed_ · `2026-05-20`
  > Add a single-entry-point `validate_parquet()` function to `R/validate_parquet.R` that dispatches to the three existin…

## 2026-05-13

- **[2026-05-11-api-service-plumber-v2-review](.cg-docs/reviews/2026-05-11-api-service-plumber-v2-review.md)** · `review` · _—_ · `2026-05-13`
  > **Review depth**: thorough **Files reviewed**: 4 (`inst/plumber/helpers.R`, `inst/plumber/plumber.R`, `tests/testthat…
- **[Programmatic plumber endpoint testing with pr$call\(\) and Hive fixtures](.cg-docs/solutions/testing-patterns/2026-05-13-plumber-programmatic-testing-with-fixtures.md)** · `solution` · _—_ · `2026-05-13`
  > Testing a plumber API without a running HTTP server is non-trivial. Three concrete issues emerged when writing integr…

## 2026-05-11

- **[API Service Layer — Plumber Endpoints \(v2\)](.cg-docs/plans/2026-05-11-api-service-plumber-v2.md)** · `plan` · _completed_ · `2026-05-11`
  > Implement a Plumber-based API service that exposes `table_maker()` and supporting discovery functions to the PIP plat…

## 2026-05-08

- **[API Service Architecture for Table Maker](.cg-docs/brainstorms/2026-05-08-api-service-architecture.md)** · `brainstorm` · _decided_ · `2026-05-08`
  > The computation engine (`table_maker()`) is complete and optimised. The next step is a Plumber-based API service laye…
- **[API Service Layer — Plumber Endpoints](.cg-docs/plans/2026-05-08-api-service-plumber.md)** · `plan` · _superseded_ · `2026-05-08`
  > Implement a Plumber-based API service that exposes `table_maker()` and supporting discovery functions to the PIP plat…

## 2026-04-30

- **[Arrow I/O and Compute Strategy: Lessons from Benchmarking](.cg-docs/solutions/performance-issues/2026-04-30-arrow-io-and-compute-lessons.md)** · `solution` · _—_ · `2026-04-30`
  > The `table_maker()` pipeline was meeting a 3s compute target in isolation but its real-world performance was unknown …

## 2026-04-29

- **[Arrow I/O Strategy Benchmark Results](.cg-docs/solutions/performance-issues/2026-04-29-arrow-vs-collapse-results.md)** · `solution` · _completed_ · `2026-04-29`
  > - **R version**: R version 4.5.2 (2025-10-31 ucrt) - **Platform**: Windows Server 2022 x64 (build 20348) / x86_64-w64…
- **[Arrow vs Collapse End-to-End Benchmark](.cg-docs/brainstorms/2026-04-29-arrow-vs-collapse-benchmark.md)** · `brainstorm` · _decided_ · `2026-04-29`
  > <!-- Valid status values: decided, in-progress, abandoned -->
- **[Arrow vs Collapse End-to-End Benchmark](.cg-docs/plans/2026-04-29-arrow-vs-collapse-benchmark.md)** · `plan` · _completed_ · `2026-04-29`
  > Measure whether pushing column selection, filtering, or partial aggregation into Arrow (before `collect()`) speeds up…
- **[Pipeline Comparison Benchmark Results](.cg-docs/solutions/performance-issues/2026-04-29-pipeline-comparison-results.md)** · `solution` · _completed_ · `2026-04-29`
  > - **R version**: R version 4.5.2 (2025-10-31 ucrt) - **Platform**: Windows Server 2022 x64 (build 20348) / x86_64-w64…

## 2026-04-28

- **[Age binning: mutating 'by' vector before compute_measures causes unknown-dimension error](.cg-docs/solutions/bugs/2026-04-28-age-binning-by-vector-mutated-before-validate.md)** · `solution` · _—_ · `2026-04-28`
  > Calling `table_maker(..., by = "age")` threw:
- **[cli >= 3.4.0 rejects glue expressions starting with a dot](.cg-docs/solutions/bugs/2026-04-28-cli-dot-prefix-glue-expression-rejected.md)** · `solution` · _—_ · `2026-04-28`
  > A `cli_abort()` call threw an error instead of the intended message:
- **[fsetdiff attributed to collapse namespace — function does not exist there](.cg-docs/solutions/bugs/2026-04-28-fsetdiff-wrong-namespace-collapse-vs-datatable.md)** · `solution` · _—_ · `2026-04-28`
  > At runtime, calling `pip_lookup()` with an unmatched triplet threw:
- **[Orchestration Strategy Benchmark](.cg-docs/plans/2026-04-28-orchestration-benchmark.md)** · `plan` · _completed_ · `2026-04-28`
  > Create a standalone benchmark script that compares orchestration strategies for `table_maker()`'s per-survey computat…
- **[Orchestration Strategy Benchmark Results](.cg-docs/solutions/performance-issues/2026-04-28-orchestration-benchmark-results.md)** · `solution` · _completed_ · `2026-04-28`
  > - **R version**: R version 4.5.2 (2025-10-31 ucrt) - **Platform**: Windows Server 2022 x64 (build 20348) / x86_64-w64…
- **[Orchestration Strategy Benchmark — Per-Slice vs Grouped vs nthreads](.cg-docs/brainstorms/2026-04-28-orchestration-benchmark.md)** · `brainstorm` · _decided_ · `2026-04-28`
  > Step 8 of the computation engine plan (`2026-04-07-computation-engine.md`) proposes a per-slice vs grouped benchmark …
- **[Refactor table_maker\(\) to Approach B — Grouped Collapse Orchestration](.cg-docs/plans/2026-04-28-table-maker-approach-b-refactor.md)** · `plan` · _completed_ · `2026-04-28`
  > Replace the per-survey `lapply()` loop in `table_maker()` (Steps 6–7) with Approach B's grouped collapse strategy: bu…

## 2026-04-27

- **[table_maker\(\) Input Parameter Structure](.cg-docs/brainstorms/2026-04-27-table-maker-input-parameters.md)** · `brainstorm` · _decided_ · `2026-04-27`
  > The Step 7 plan defines `table_maker(country_code, year, welfare_type, ...)` with three separate vectors. Filtering t…

## 2026-04-16

- **[Dimension Pre-Filter: Partial Match with NA Fill](.cg-docs/brainstorms/2026-04-16-dimension-prefilter-partial-match.md)** · `brainstorm` · _decided_ · `2026-04-16`
  > The computation engine plan (Step 7, `table_maker()`) originally specified a strict dimension pre-filter: surveys mis…

## 2026-04-14

- **[data.table column name shadows function argument in filter expression](.cg-docs/solutions/bugs/2026-04-14-datatable-column-shadows-function-argument.md)** · `solution` · _—_ · `2026-04-14`
  > `load_survey_microdata("COL", 2010L, "INC")` returned all rows from the manifest instead of the single matching row. …
- **[Hardcoded network paths in .onLoad\(\) break portability across machines](.cg-docs/solutions/environment-issues/2026-04-14-hardcoded-paths-in-onload.md)** · `solution` · _—_ · `2026-04-14`
  > The `piptm` package loaded correctly on the original developer's machine (where `Y:/` was mapped to the PIP network s…
- **[load_surveys\(\) silently skips missing partitions when path helper is not shared](.cg-docs/solutions/bugs/2026-04-14-load-surveys-silent-partial-miss.md)** · `solution` · _—_ · `2026-04-14`
  > When a manifest entry referred to a partition directory that did not exist on disk, `load_surveys()` returned a resul…
- **[Partial-miss regression test pattern for batch data loaders](.cg-docs/solutions/testing-patterns/2026-04-14-partial-miss-regression-test-batch-loaders.md)** · `solution` · _—_ · `2026-04-14`
  > A batch loading function (`load_surveys()`) silently dropped surveys when their partition directories were missing fr…

## 2026-04-07

- **[Computation Engine Design — Family-Based Orchestrator](.cg-docs/brainstorms/2026-04-07-computation-engine-design.md)** · `brainstorm` · _decided_ · `2026-04-07`
  > With Phase 0 (Arrow dataset generation, manifest system, data loading) largely in place, the project needs to design …
- **[Computation Engine — Family-Based Orchestrator](.cg-docs/plans/2026-04-07-computation-engine.md)** · `plan` · _active_ · `2026-04-07`
  > Implement the core computation engine for {piptm}: a family-based measure orchestrator that computes indicators acros…

## 2026-04-03

- **[Manifest Generation and Version Partition Filtering](.cg-docs/brainstorms/2026-04-03-manifest-generation-version-partition.md)** · `brainstorm` · _decided_ · `2026-04-03`
  > The March 17 brainstorm established the multi-release manifest architecture. Since then, the Arrow dataset partition …
- **[Manifest Generation and Version Partition Filtering](.cg-docs/plans/2026-04-03-manifest-generation-version-partition.md)** · `plan` · _active_ · `2026-04-03`
  > Transition the manifest from storing physical `file_path` per entry to storing four logical partition filter keys (`c…
- **[NULL .ALLOWED_COLS_GEN causes .validate_for_write\(\) to reject all schema-valid columns](.cg-docs/solutions/bugs/2026-04-03-null-allowed-cols-gen-validate-for-write.md)** · `solution` · _—_ · `2026-04-03`
  > `generate_arrow_dataset()` returned an `"error"` row for every survey with this message:

## 2026-04-02

- **[Version as partition key with manifest-based resolution](.cg-docs/brainstorms/2026-04-02-version-partition-and-manifest-resolution.md)** · `brainstorm` · _decided_ · `2026-04-02`
  > The `prepare_for_arrow()` pipeline in `{pipdata}` now injects a `version` column (e.g. `"v01_v04"`, derived from `met…
- **[Version as partition key with manifest-based resolution](.cg-docs/plans/2026-04-02-version-partition-and-manifest-resolution.md)** · `plan` · _active_ · `2026-04-02`
  > Add `version` (e.g. `"v01_v04"`) as a 4th Hive partition key in the Arrow repository so that multiple survey versions…

## 2026-03-17

- **[Arrow Data Preparation Pipeline](.cg-docs/plans/2026-03-17-arrow-data-preparation.md)** · `plan` · _active_ · `2026-03-17`
  > Implement the data preparation pipeline that takes clean survey datasets produced by {pipdata} (`.qs2` files) and gen…
- **[Efficient FGT Poverty Measure Computation Design](.cg-docs/brainstorms/2026-03-17-fgt-computation-design.md)** · `brainstorm` · _decided_ · `2026-03-17`
  > Before implementing the computation engine, we needed to design the most efficient strategy for computing Foster-Gree…
- **[Multi-Release Manifest Architecture](.cg-docs/brainstorms/2026-03-17-multi-release-manifest-architecture.md)** · `brainstorm` · _decided_ · `2026-03-17`
  > The original data pipeline architecture brainstorm (2026-03-16) established a Manifest-First with Lazy Validation app…

## 2026-03-16

- **[Data Pipeline Architecture — Ingestion, Manifest, and Computation Design](.cg-docs/brainstorms/2026-03-16-data-pipeline-architecture.md)** · `brainstorm` · _decided_ · `2026-03-16`
  > The {piptm} package is the computation engine for the PIP Table Maker. Before implementing any code, we needed to cla…

## Roadmap Features

- **[API Contract — Markdown with OpenAPI-Style Schemas](roadmap.json#api-contract-openapi)** · `feature` · _idea_ · `—`
  > API Contract — Markdown with OpenAPI-Style Schemas
- **[API validation and plumber endpoint integration](roadmap.json#api-threshold-validation)** · `feature` · _done_ · `—`
  > API validation and plumber endpoint integration
- **[API value formatting and string NR response contract](roadmap.json#api-value-formatting-nr-response-contract)** · `feature` · _idea_ · `—`
  > API value formatting and string NR response contract
- **[Arrow push-down vs. in-memory compute benchmark](roadmap.json#arrow-vs-collapse-benchmark)** · `feature` · _done_ · `—`
  > Arrow push-down vs. in-memory compute benchmark
- **[Family-based computation orchestrator \(compute_measures\)](roadmap.json#computation-engine-family-orchestrator)** · `feature` · _done_ · `—`
  > Family-based computation orchestrator (compute_measures)
- **[CRAN readiness \(devtools::check clean\)](roadmap.json#cran-readiness)** · `feature` · _planned_ · `—`
  > CRAN readiness (devtools::check clean)
- **[Data quality contracts and multi-file guard](roadmap.json#data-quality-contracts)** · `feature` · _done_ · `—`
  > Data quality contracts and multi-file guard
- **[Description endpoint cache key generation](roadmap.json#description-endpoint-cache-key-generation)** · `feature` · _idea_ · `—`
  > Description endpoint cache key generation
- **[/description Endpoint — Dynamic Table Description Generation](roadmap.json#description-endpoint-dynamic-table-description)** · `feature` · _done_ · `—`
  > /description Endpoint — Dynamic Table Description Generation
- **[Disaggregation across dimensions \(gender, area, education, age\)](roadmap.json#dimension-disaggregation)** · `feature` · _done_ · `—`
  > Disaggregation across dimensions (gender, area, education, age)
- **[Dimension pre-filter: exclude partial-match surveys](roadmap.json#dimension-partial-match-exclusion)** · `feature` · _done_ · `—`
  > Dimension pre-filter: exclude partial-match surveys
- **[Documentation: API reference and developer guide](roadmap.json#documentation-api-dev)** · `feature` · _planned_ · `—`
  > Documentation: API reference and developer guide
- **[Error handling, logging, and request tracing](roadmap.json#error-handling-logging)** · `feature` · _active_ · `—`
  > Error handling, logging, and request tracing
- **[Family-level compute functions](roadmap.json#family-compute-functions)** · `feature` · _done_ · `—`
  > Family-level compute functions
- **[HTML Description Renderer + Wording Quality Improvements](roadmap.json#html-description-renderer-wording-quality-improvements)** · `feature` · _done_ · `—`
  > HTML Description Renderer + Wording Quality Improvements
- **[load_surveys\(\) data loading with manifest resolution](roadmap.json#load-surveys-data-loading)** · `feature` · _done_ · `—`
  > load_surveys() data loading with manifest resolution
- **[Manifest generation and partition-filter loading](roadmap.json#manifest-generation-partition-filter)** · `feature` · _done_ · `—`
  > Manifest generation and partition-filter loading
- **[Measure registry and input validation](roadmap.json#measure-registry)** · `feature` · _done_ · `—`
  > Measure registry and input validation
- **[obs_share and pop_share measures](roadmap.json#obs-share-pop-share)** · `feature` · _done_ · `—`
  > obs_share and pop_share measures
- **[Orchestration: batch vs. per-survey optimization](roadmap.json#orchestration-batch-vs-per-survey)** · `feature` · _done_ · `—`
  > Orchestration: batch vs. per-survey optimization
- **[Parquet file validation \(schema + data checks\)](roadmap.json#parquet-validation-schema-data)** · `feature` · _active_ · `—`
  > Parquet file validation (schema + data checks)
- **[Performance benchmarking and profiling](roadmap.json#performance-profiling)** · `feature` · _active_ · `—`
  > Performance benchmarking and profiling
- **[pip_lookup\(\) triplet-to-pip_id resolver](roadmap.json#pip-lookup-triplet-resolver)** · `feature` · _done_ · `—`
  > pip_lookup() triplet-to-pip_id resolver
- **[Plumber /lookup endpoint](roadmap.json#plumber-lookup-endpoint)** · `feature` · _done_ · `—`
  > Plumber /lookup endpoint
- **[Plumber /table endpoint \(GET/POST\)](roadmap.json#plumber-table-endpoint)** · `feature` · _done_ · `—`
  > Plumber /table endpoint (GET/POST)
- **[pop_share_threshold parameter and cell suppression logic](roadmap.json#pop-share-threshold-suppression)** · `feature` · _done_ · `—`
  > pop_share_threshold parameter and cell suppression logic
- **[API PPP parameter validation refactor](roadmap.json#ppp-api-input-validation)** · `feature` · _done_ · `—`
  > API PPP parameter validation refactor
- **[PPP edge-case test coverage](roadmap.json#ppp-edge-case-test-coverage)** · `feature` · _done_ · `—`
  > PPP edge-case test coverage
- **[PPP welfare column resolution in load_surveys\(\) / load_survey_microdata\(\)](roadmap.json#ppp-load-data-resolution)** · `feature` · _done_ · `—`
  > PPP welfare column resolution in load_surveys() / load_survey_microdata()
- **[Structured Cell Definition table for share measures](roadmap.json#structured-cell-definition-table-for-share-measures)** · `feature` · _done_ · `—`
  > Structured Cell Definition table for share measures
- **[Structured JSON output format for GET|POST /metadata](roadmap.json#structured-json-output-format-for-get-post-metadata)** · `feature` · _idea_ · `—`
  > Structured JSON output format for GET|POST /metadata
- **[/table/download has no flat rows to receive under the new cells\[\] response format](roadmap.json#table-download-has-no-flat-rows-under-cells-response-format)** · `feature` · _done_ · `—`
  > /table/download has no flat rows to receive under the new cells[] response format
- **[table_maker\(\) with dual input patterns \(pip_id and triplets\)](roadmap.json#table-maker-dual-input)** · `feature` · _done_ · `—`
  > table_maker() with dual input patterns (pip_id and triplets)
- **[Table Metadata Rework and Decoupling from table_maker\(\)](roadmap.json#table-metadata-rework-and-decoupling-from-table-maker)** · `feature` · _done_ · `—`
  > Table Metadata Rework and Decoupling from table_maker()
- **[/table request contract: explicit slot parameters replacing ordered by](roadmap.json#table-request-contract-explicit-slot-parameters-replacing-ordered-by)** · `feature` · _done_ · `—`
  > /table request contract: explicit slot parameters replacing ordered by
- **[/table response format: layout slot assignment for the UI](roadmap.json#table-response-format-layout-slot-assignment)** · `feature` · _done_ · `—`
  > /table response format: layout slot assignment for the UI
- **[Unit test suite \(≥90% coverage\)](roadmap.json#unit-test-coverage)** · `feature` · _active_ · `—`
  > Unit test suite (≥90% coverage)
- **[User-facing API error messages](roadmap.json#user-facing-api-error-messages)** · `feature` · _done_ · `—`
  > User-facing API error messages
- **[Version as partition key with manifest-based resolution](roadmap.json#version-partition-key)** · `feature` · _done_ · `—`
  > Version as partition key with manifest-based resolution
