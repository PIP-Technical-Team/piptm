---
date: 2026-12-01
title: "Table generation fails with generic error when a legacy-schema survey (STP_2000) is combined with other surveys"
category: "bugs"
type: "bug"
language: "R"
tags: [api, table, load_surveys, arrow, parquet, schema, dictionary-encoding, int32, legacy-data, generic-error, error-handling, STP, filter_base]
root-cause: "30 legacy Parquet files (e.g. STP_2000_IOF_CON_ALL) store gender/area/educat* as dictionary<string> instead of int32, so Arrow cannot read them together with int32 surveys, and the failure surfaced as the generic fallback error"
severity: "P2"
test-written: "yes"
fix-confirmed: "yes"
red-phase-confirmed: "yes"
expected-behavior-source: "user-requirement"
test-gap: "fixture-gap"
---

# Table generation fails with generic error when a legacy-schema survey (STP_2000) is combined with other surveys

## Symptom

`GET /table` returned HTTP 422 with the generic message
`"Something went wrong processing this request."` when the survey from
Sao Tome and Principe was selected together with other surveys. The report
attributed it to the country name's special characters.

Reported request (release `20260401_TEST`): 14 `pip_id` values (10 distinct)
including `STP_2000_IOF_CON_ALL`, with `column=pov_status`, `row=gender`,
`superColumn=area`, `superRow=educat4` and a `gender`/`area` `filter_base`.

## Expected Behavior Source

**User requirement** (supported by the documented `/table` contract of
"up to 15 surveys"): selecting several surveys must produce a table, and when a
survey genuinely cannot be used the user must be told which one and why,
instead of the generic fallback. The Arrow schema contract that the data
violates is defined in `R/schema.R` (`pip_arrow_schema()`): every optional
dimension is `int32`, except the continuous `age`/`hsize` which are `float64`.

## Root Cause

The country name was a red herring. `/table` only receives `pip_id`, and a
first reproduction test built around a UTF-8 country name **passed on the
unmodified code**, which is what exposed the wrong hypothesis.

The real cause is a data defect. `STP_2000_IOF_CON_ALL` is stored with
`gender`, `area` and `educat4` (also `educat5`/`educat7`) as
`dictionary<string>` columns (values `"male"`, `"female"`, `"urban"`, ...)
while the pipeline schema and almost every other survey use `int32` codes.
`load_surveys()` opens all requested survey files as one Arrow dataset, so
combining that file with an `int32` survey fails inside Arrow
(`Unsupported cast from int32 to dictionary` or
`Failed to parse string: 'male' as a scalar of type int32`). The error is
unmapped, so the API reports the generic message. Alone, the same survey fails
differently: integer `filter_base` codes never match the string values, which
was reported as "No survey observations matched the selected sample filters".

Local replay of the reported request on the real repository:

| Request | Result |
|---|---|
| Exact URL (14 ids) | 422 |
| De-duplicated (10 ids) | 422 |
| `STP_2000` alone | 422 |
| Exact URL without `STP_2000` | 200 |
| De-duplicated without `STP_2000` | 200 |

Duplicated `pip_id` values in the URL are harmless. `ALB_2017` and `FSM_2005`
have correct types but lack `area`, so the filter excludes them with a warning.

### It is not one file: 30 surveys need regenerating

A read-only footer scan of all 1,460 files in `20260401_TEST` against the
canonical schema (57 s, 0 unreadable) found **30 surveys / 201 column
mismatches**, all consumption (`CON`) surveys from 2000-2006 on `v01` versions,
consistent with one old ingestion batch:

- `gender`, `area`, `educat4`, `educat5`, `educat7`: dictionary-encoded strings
  instead of `int32`.
- `age`, `hsize`: `int32` instead of `float64`.

Affected `pip_id`s: BEN_2003_QUIBB, BFA_2003_ECVM, CIV_2002_ENV,
CMR_2001_ECAM-II, COG_2005_ECOM, EGY_2004_HIECS, ETH_2004_HICES,
GIN_2002_EIBEP, GMB_2003_HIS, IRN_2005_HEIS, LSO_2002_HBS, MDG_2001_EPM,
MOZ_2002_IAF, MRT_2004_EPCV, MUS_2006_HBS, MWI_2004_IHS-II, NAM_2003_NHIES,
NGA_2003_LSS, RWA_2000_EICV-I, SEN_2001_ESAM-II, SLE_2003_SLIHS,
**STP_2000_IOF**, SWZ_2000_HIES, TCD_2003_ECOSIT-II, TGO_2006_QUIBB,
TZA_2000_HBS, UGA_2002_UNHS, UZB_2003_HBS, ZAF_2005_IES, ZMB_2006_LCMS-V
(all `_CON_ALL`).

Mixing `int32` and `float64` `age`/`hsize` does **not** fail (Arrow widens it;
the combined column's class depends on file order) and no fractional values
were found in 40 sampled healthy surveys, so nothing is truncated. Only the
dictionary-string columns break requests. Only `20260401_TEST` was audited;
older releases were deliberately out of scope.

## Reproduction Test

`tests/testthat/test-api-table-mixed-schema.R`, driving the real Plumber router
with an int32-gender survey and a legacy dictionary-string-gender survey:

1. PAN (int32) + STP-style (dictionary) requested together by `gender` must
   return 422 with
   `"Survey STP_2000_IOF_INC_ALL could not be combined with the other selected surveys because its Gender data is stored in a different format. Please remove it from your selection and try again."`
2. A single legacy survey with an integer `filter_base` must return 422 with
   `"Survey STP_2000_IOF_INC_ALL stores its Gender data in a format that cannot be filtered. Remove the filter or choose a different survey."`

Red phase: test 1 failed with the generic message and the Arrow error
`Failed to parse string: 'female' as a scalar of type int32` (confirmed on the
reporter's machine); test 2 failed with the misleading "No survey observations
matched..." message. The first test (UTF-8 country name) was deleted because it
passed on broken code.

## Test Gap

`fixture-gap`. Fixtures wrote `gender`/`area` as strings in some tests and as
`int32` in others, but no test ever requested surveys with different column
storage types in the same call. The data defect was invisible until a real
legacy file met a healthy one. A related flawed fixture was repaired: the
existing 0-row `filter_base` test in `test-api-endpoints.R` used a string-typed
`area` column, which exercised the unfilterable-legacy shape by accident; it now
uses an `int32` `area` so it tests the genuine "valid column, no matching rows"
branch.

## Fix

The data itself must be regenerated in `{pipdata}` (the 30 surveys above, with
`int32` codes for the dimensions and `float64` for `age`/`hsize`). That is
outside this repository and was not done here. In `piptm`, `load_surveys()`
(`R/load_data.R`) now diagnoses the failure instead of reporting a generic
error, **only on the failure path** so healthy requests pay no extra network
reads:

```r
dt <- tryCatch(
  .read_arrow(),
  error = function(e) {
    .abort_on_schema_conflict(parquet_files, entries_dt, columns, release)
    stop(e)   # re-signal when no schema conflict explains it
  }
)
if (nrow(dt) == 0L && length(filter_vars) > 0L) {
  .abort_on_unfilterable_columns(parquet_files, entries_dt, filter_vars, release)
}
```

New helpers read per-file Parquet schemas (`.survey_column_types()`), pick the
majority type as reference (ties prefer an integer type) to find deviating
surveys (`.find_schema_conflicts()`), and raise `piptm_abort()` with the
user-facing messages above, resolving UI labels (e.g. "Gender").

Replay on real data now returns the specific message for the reported URL
(naming `STP_2000_IOF_CON_ALL`), and healthy combinations still return 200.

**Separate branch** `feat/arrow-schema-audit` (git worktree
`../piptm-schema-audit`, uncommitted): adds exported
`piptm_audit_arrow_schema(release)` which lists every nonconforming survey and
column (and unreadable files), with tests. On the real release it reproduces
the 30 surveys / 201 rows exactly. It also introduces the shared constant
`.PIPTM_CONTINUOUS_DIMS` in `R/schema.R`. Run it after each ingestion.

Verification: the two reproduction tests pass; the full suite has 3 failing
tests that fail identically on unmodified HEAD (the error-coverage audit, which
flags only `R/cell_explanation.R`; `test-errors.R` `table_maker() empty pip_id...`;
`test-table-maker-suppression.R` share-family masking), so 0 regressions.

## Lessons Learned

- **fixture-gap:** when a function combines several data files, tests need a
  case where the files disagree on storage type, not only on values. Real
  repository defects (here, one old ingestion batch) appear as mixed schemas.
- **Verify the trigger before writing the test.** The bug report blamed the
  country name; a test built on that premise passed on broken code. Replaying the
  exact request against real data and bisecting it (remove one survey at a time)
  found the cause in minutes. A test that passes on the unmodified code is
  evidence the hypothesis is wrong, not that the code is fine.
- **Opaque third-party errors must not reach the generic fallback.** Anything
  Arrow throws during a multi-file read is currently unmapped. Diagnosing on the
  failure path gives users an actionable message at no cost to healthy requests.
- **Treat a data-quality defect as a data problem first.** The cleaner fix is to
  regenerate the files; the package guard is defence in depth, and a schema audit
  (`piptm_audit_arrow_schema()`) is the way to find the whole class of problem
  rather than the one reported survey. The pre-write validation in `{pipdata}`
  should enforce `int32` for these columns so a legacy batch cannot pass again.

## Related

None found in `.cg-docs/solutions/bugs/`. Relevant context:
`.cg-docs/solutions/data-quality/2026-06-11-arrow-schema-expansion-propagation-pattern.md`
(schema expansion rule) and
`.cg-docs/solutions/data-quality/2026-05-21-arrow-multifile-partition-sort-violation.md`
(other Arrow multi-file hazards).
