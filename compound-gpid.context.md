---
cg-schema-version: "2026-04-30"
---

# Project Context — Table Maker

Project-specific facts, data source conventions, and domain rules that help
Compound GPID agents work effectively in this codebase. Updated as new
knowledge is discovered.

---

## Arrow / Parquet Data Repository

### Physical layout

- Location: UNC share `//pip-server/pip/PIP_ingestion_pipeline_v2/pip_repository/tm_data/arrow`
  (replace `pip-server` with the actual internal server name — not committed to version control)
- Partition path: `country_code=X / surveyid_year=Y / welfare_type=Z / version=V / <pip_id>-0.parquet`
- **Base columns**: 30 optional + required columns (see `piptm::pip_allowed_cols()`), plus
  one or more `welfare_*` columns per file (e.g. `welfare_lcu`, `welfare_ppp_2017_01_02`).
  Required (always present): `country_code`, `surveyid_year`, `welfare_type`, `version`,
  `pip_id`, `weight`. Optional breakdown dimensions: `gender`, `area`, `educat4`, `educat5`,
  `educat7`, `age`, `hsize`, `imp_wat_rec`, `imp_san_rec`, `electricity`, `lstatus`,
  `lstatus_year`, `empstat`, `empstat_2`, `empstat_year`, `empstat_2_year`,
  `industrycat10`, `industrycat10_2`, `industrycat10_year`, `industrycat10_2_year`,
  `industrycat4`, `industrycat4_2`, `industrycat4_year`, `industrycat4_2_year`.
- Dictionary-encoded columns (integer index, not plain string): `gender`, `area`, `educat4`, `educat5`, `educat7`
- All other optional columns are `int32` (not dictionary-encoded).
- Survey sizes range from ~7,500 to ~525,000 rows; median ~49,000 rows

### I/O characteristics (measured, 50-iteration resample, 15 surveys)

| Approach | Median (s) | Notes |
|---|---|---|
| All 14 columns | 1.658s | Current `load_surveys()` baseline |
| 6 needed columns | 0.524s | 68% faster — column pruning before `collect()` |
| 6 cols + Arrow sort | 3.337s | 77% overhead vs pruned; not worth it |

- Each scan over the UNC share carries ~400–600ms fixed overhead regardless of
  column count. Scan count matters as much as byte count.
- OS file cache can make single I/O measurements appear misleadingly fast
  (~157ms vs ~524ms repeated). Always benchmark with 30+ iterations.

### Arrow query rules

1. `select()` MUST happen before `collect()` to skip bytes on the network.
   Subsetting after `collect()` provides no I/O benefit.
2. Dictionary-encoded columns (`gender`, `area`, `educat4`, `educat5`,
   `educat7`) must be cast to character with
   `mutate(across(all_of(dict_cols), as.character))` before any
   `group_by + summarise` pushed across multiple Parquet files.
   Reason: files may encode the same category with different integer indices;
   Arrow raises `NotImplemented: Unifying differing dictionaries` without the cast.
3. After `collect()` into R, Arrow automatically converts dict columns to R
   factors. No cast needed for R-side grouping.
4. Arrow CAN sort rows (`arrange()`), but this is expensive over a network
   share (~800ms overhead for 15 surveys). R's `setorder()` on in-memory data
   is far cheaper.
5. **One file per partition — enforced**. Each leaf directory must contain
   exactly one `.parquet` file. `open_dataset()` on multiple files concatenates
   them in file-system order, breaking the within-survey welfare sort invariant
   that `compute_inequality()` relies on. `.build_parquet_paths()` aborts with
   an explicit error if more than one file is found. Do not remove this guard
   without re-establishing and testing the sort contract for the multi-file case.
   See `.cg-docs/solutions/data-quality/2026-05-21-arrow-multifile-partition-sort-violation.md`.

### Schema expansion rule (established 2026-06-11)

When adding new optional columns to the schema, **6 locations must be updated
atomically** — missing any one causes false "extra column" errors:

1. `piptm/R/schema.R` — `pip_arrow_schema()` fields list
2. `piptm/R/validate_parquet.R` — `.vp_canonical_schema()` Arrow schema
3. `pipdata/R/arrow_prep.R` — `validate_pre_write()` §4.8 `optional_dim_cols`
4. `pipdata/R/arrow_prep.R` — `prepare_for_arrow()` `optional_dim_cols`
5. `pipdata/R/arrow_generation.R` — `.validate_for_write()` `optional_dims`
6. `pipdata/R/arrow_generation.R` — `write_survey_parquet()` `dim_cols`

Pass-through `int32` columns (no standardisation needed) also require an
explicit `as.integer()` cast in `prepare_for_arrow()` Step 3b, because survey
microdata often stores them as `numeric` and Arrow's `as_arrow_table(schema)`
rejects type mismatches.

See `.cg-docs/solutions/data-quality/2026-06-11-arrow-schema-expansion-propagation-pattern.md`.

---

## Measure Registry and Arrow Feasibility

The `.MEASURE_REGISTRY` in `R/measures.R` maps 19 measures to three families:
`poverty` (5), `inequality` (2), `welfare` (12).

Arrow push-down feasibility (as of 2026-04-30):

| Feasible in Arrow | Measures |
|---|---|
| ✅ Yes | `headcount`, `poverty_gap`, `severity`, `watts`, `pop_poverty`, `mean`, `sd`, `var`, `min`, `max`, `nobs`, `sum`, `mld` |
| ⚠️ Arrow unweighted only (wrong for PIP) | `p10`, `p25`, `p75`, `p90`, `median` — PIP uses weighted quantiles; Arrow's `quantile()`/`median()` are unweighted |
| ❌ No | `gini` — requires sorted welfare vector for Lorenz curve; not a single-pass scalar aggregate |

### Gini pre-sort contract (established 2026-05-21)

`compute_inequality()` does **not** sort welfare internally. The sort guarantee
flows from the upstream pipeline:
`pipdata::generate_arrow_dataset()` sorts by welfare on write →
`write_survey_parquet()` (Arrow preserves row order) →
`load_surveys()` (`open_dataset` + `collect` preserves order).

Enforcement layers:
- `is.unsorted(welfare_v)` guard in the `by = NULL` path of `compute_inequality()` — errors immediately.
- `length(files) > 1L` guard in `.build_parquet_paths()` — prevents multi-file concatenation from silently breaking the sort.
- `anyNA(welfare_v)` / `anyNA(w)` guards — prevent `collapse` silent NA-drop from biasing results.

If the upstream pipeline ever shards a survey into multiple files, the
multi-file guard fires immediately. Fix: write a single sorted file, then
remove the guard only after the sort contract is re-verified.
See `.cg-docs/solutions/data-quality/2026-05-21-arrow-multifile-partition-sort-violation.md`.

---

## Benchmark Conventions

- Use `proc.time()` splits to separate I/O and compute phases.
- Resample surveys each iteration (`set.seed(BASE_SEED + i)`) so per-iteration
  variance reflects realistic survey size mix, not just OS noise.
- Always run a correctness check on a small fixture before the benchmark loop.
- Adopt threshold: ≥15% improvement required to change the production pipeline.
- Benchmark scripts live in `benchmarks/`; results docs in
  `.cg-docs/solutions/performance-issues/`.

---

## Key Performance Numbers (2026-04-30, live data, 15 surveys, 50 iterations)

### Orchestration (in-memory compute, warm cache)
- Approach A (per-survey lapply): 0.432s
- Approach B (batch GRP): 0.127s — **72% faster** — ADOPTED

### Arrow I/O (cold network reads)
- Full 14-col read: 1.658s
- Column-pruned 6-col read: 0.524s — **68% faster** — ADOPTED (2026-05-21, `cols` param in `load_surveys()`)

### Pipeline E2E (I/O + compute, 15 surveys × headcount/gini/mean/median × gender/area/educat4)
- A1 Current (all cols): 2.370s
- A2 Column-pruned: 1.675s — **29% faster**
- A3 Arrow push-down (genuine, 2 scans): TBD — script updated, not yet re-run

---

## Workspace Notes

- **pipdata**: The pipdata package is a data preparation and validation pipeline that transforms raw household survey data from Datalibweb (DLW) into cleaned, versioned, and analysis-ready datasets. It also prepares inputs for table maker project: creates arrow files, manifest documents and variable specifications.

## API Endpoint Contract Conventions

### Cross-endpoint payload-shape coupling (established 2026-10-22)

`/table/download` accepts rows "shaped like the `/table` response" without
any enforced type/schema link between the two endpoints — this coupling is
documented only informally in `docs/api-contract.md`, not via a shared
function call or type. When `/table`'s `value` field changed from raw
numeric to a formatted display string (scaled percentages, the `"NR"`
masking sentinel), `/table/download`'s blind `as.numeric(value)` coercion
silently corrupted both the sentinel and the scale (see
`.cg-docs/solutions/bugs/2026-10-22-table-download-format-contract-leakage.md`).

**Rule for future endpoint changes**: whenever a producing endpoint's
*output shape* (not just its values) changes, grep every other endpoint
documented as consuming "a payload shaped like \<producing endpoint\>'s
response," not just direct function callers — format contracts between
Plumber endpoints are not enforced by the type system and will not surface
in a dependency/call-graph search.

### Second confirming instance (2026-10-26): `/table` Approach C reshape

The same cross-endpoint coupling risk fired again, as the rule above
predicted: when `/table`'s response was reshaped from flat rows to Approach
C (per-survey `layout` + dense `cells[]`, see
`.cg-docs/plans/2026-10-26-table-layout-cells-response-format.md`),
`/table/download`'s `rbindlist()` of an array of flat row objects was
knowingly left unmodified and now throws a `500 Internal server error` when
handed a nested payload (pinned via a characterization test in
`tests/testthat/test-api-table-download.R`). This was treated as an
accepted, documented, temporary incompatibility (tracked by roadmap feature
`table-download-has-no-flat-rows-under-cells-response-format`) rather than
a silent corruption this time, because the 2026-10-22 rule above was
consulted during planning — confirming the rule is worth checking on every
`/table` shape change until the two endpoints share an enforced contract.

### Approach C download boundary hardening (established 2026-10-26)

`POST /table/download` now uses the exported, registry-free
`flatten_table_response()` boundary to convert Approach C payloads into Shape
A export rows. Keep this flattener separate from registry-backed `/table`
serialization, validate JSON values rather than only key presence, reject
duplicate/reserved column-name collisions before named-list assignment, and
preserve formatted measure strings such as `"NR"` verbatim. See
`.cg-docs/solutions/bugs/2026-10-26-table-download-approach-c-hardening.md`.

### Query-parameter validator hardening and empty-value semantics (established 2026-11-04)

When migrating endpoints from `POST` (JSON body) to `GET` (query parameters):

1. **Guard nested-JSON flattening**: Before `unlist()` on parsed JSON strings, verify the value is a flat vector. Reject data frames, named lists, and recursively-nested structures that would silently corrupt data via flattening. Example: `{"age_group": {"min": 1, "max": 5}}` must error, not flatten to `c(1, 5)`. Apply `!is.null(dim(x))`, `!is.null(names(x))`, and recursive list checks before unlisting.

2. **Empty-value disable semantics are contract-significant**: Over GET, omitting a param means `NULL` in the request builder, but explicitly empty (`?param=`) parses as the string `""` in the query string. The disable pattern depends on this distinction. Tests must assert both cases: missing (NULL) and empty string ("") separately at router level, checking payload structure (not just HTTP status).

3. **Give all handler-validated params `NULL` defaults**: Missing required params crash at plumber's binding layer (500) before reaching the handler. Provide `function(param = NULL, ...)` so missing values reach validation logic and return 400.

4. **Simplify JSON parsing options**: Set `simplifyDataFrame = FALSE, simplifyMatrix = FALSE` in `fromJSON()` to avoid unnecessary frame/matrix allocations for malformed/object input.

See `.cg-docs/solutions/testing-patterns/2026-11-04-query-parameter-endpoint-migration-testing.md` for full implementation details and test patterns.

### Bounded adaptive prose and array-serialization contracts (established 2026-11-09)

When endpoints return natural-language explanations of user-configured multi-dimensional grids (e.g. `GET /cell-definition`):

1. **Never emit unbounded Cartesian products**: Multi-dimensional tables explode exponentially ($N_1 \times N_2 \times N_3 \times N_4$). Cap combined enumeration at small cardinalities ($\le 4$ total cells). Above 4 cells, switch to an additive, factorized per-slot breakdown (1 line per active layout slot, max 4 lines) plus 1 concrete combined example cell.
2. **Always wrap array-contract fields as `as.list()` in R**: In Plumber with `auto_unbox = TRUE`, single-element character vectors (`c("...")`) unbox to bare JSON strings (`"items": "..."`), breaking frontend clients that expect an array (`"items": ["..."]`). Using `as.list()` prevents scalar unboxing even for length-1 arrays.
3. **Guard fallback paths against false counts**: When metadata or registries are unavailable, drop numeric count suffixes entirely rather than deriving false cell counts from dummy fallback items.

See `.cg-docs/solutions/testing-patterns/2026-11-09-bounded-adaptive-prose-enumeration.md` for full details.

### Shared table-parameter parity for metadata and compute paths (established 2026-11-13)

When table-shaping parameters are accepted by both compute and metadata flows
(`table_maker()` and `build_description_model()`), enforce domain rules in
`R/table_params.R:.validate_and_normalize_table_params()` and treat endpoint
validators as transport-only guards.

Rules:

1. **Centralize slot-shape validation in the shared helper**: `column`, `row`,
   `superColumn`, `superRow` must be scalar non-empty strings, filled
   left-to-right with no gaps, and must not duplicate each other.
2. **Enforce `pov_status` + `poverty_line` coherence upstream**: if
   `pov_status` appears in disaggregation, require a single positive finite
   poverty line at shared-validation time so direct metadata calls cannot bypass
   the invariant.
3. **Normalize empty filter intent explicitly**: treat `filter_base = list()`
   as no-filter (`NULL`) rather than malformed input.
4. **Avoid repeated registry scans per metadata section**: derive role-specific
   slices once per request and pass them through section builders.

Reference:
`.cg-docs/solutions/bugs/2026-11-13-metadata-direct-caller-validation-parity.md`.

### Layout-slot validation is a parent-child dependency rule, not a fill order (established 2026-11-16)

**Supersedes rule 1 of the section above.** `column`, `row`, `superColumn`,
`superRow` are no longer validated as "filled left-to-right with no gaps."
The real constraint is two independent parent-child dependencies:

1. `column` and `row` are independent — either may be used alone, or
   together, in any request argument order.
2. `superColumn` requires `column` to be filled.
3. `superRow` requires `row` to be filled.
4. `superColumn` and `superRow` are independent of each other.

A request previously rejected (e.g. `row` alone, or `column` + `superColumn`
without `row`) is now valid. This is enforced identically in
`inst/plumber/helpers.R` (`.validate_table_shape()`) and
`R/table_params.R` (`.validate_and_normalize_table_params()`), using shared
error-message constants `.PIPTM_SUPERCOLUMN_DEPENDENCY_USER_ERROR` /
`.PIPTM_SUPERROW_DEPENDENCY_USER_ERROR` in `R/errors.R`. The PIP UI displays
these error strings verbatim, so any future wording change must happen in
`R/errors.R` only, not in either validator.

Also fixed alongside this change: direct R callers passing layout slots
without a `by` vector now have `by` derived from the slot values
(`if (is.null(by) && length(slot_dims) > 0L) by <- slot_dims`), so dimension
validation and the `pov_status` + `poverty_line` coherence rule above are not
silently bypassed at the direct-call boundary.

Reference:
`.cg-docs/solutions/data-quality/2026-11-16-layout-slot-dependency-validation.md`.

### CSV encoding for spreadsheet downloads (established 2026-12-14)

`POST /table/download` writes CSV with a UTF-8 BOM so spreadsheet applications
can detect the encoding after the HTTP response has been saved. Preserve Unicode
labels and test the BOM, first column name, and non-ASCII label round-trip.
The real-data regression requires `PIPTM_ARROW_ROOT`; Excel and external CSV
consumer compatibility require separate verification. See
`.cg-docs/solutions/bugs/2026-12-14-csv-utf8-bom-excel.md`.
