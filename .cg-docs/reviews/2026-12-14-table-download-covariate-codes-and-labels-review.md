---
date: 2026-12-14
depth: full
type: standard
plan: .cg-docs/plans/2026-12-14-table-download-covariate-codes-and-labels.md
findings:
  P1.1: fixed
  P2.1: fixed
  P2.2: fixed
  P2.3: fixed
  P2.4: fixed
  P2.5: fixed
  P2.6: fixed
  P2.7: fixed
  P2.8: fixed
  P2.9: fixed
  P2.10: fixed
---

# Review Report: Paired Covariate Code/Label Export

- Review mode: full, explicitly requested; autofix enabled for safe findings.
- Scope: six implementation/test/documentation files, active-state diff,
  untracked plan/report and three requested example CSVs. No generated views read.
- All ten dispatched reviewers returned usable findings or explicit verification.
- Consolidated findings: 11 (P0: 0, P1: 1, P2: 10, P3: 0).
- Line references below refer to the pre-autofix reviewed source.

## P1 - Must Fix Before Merge

### P1.1: Numeric category identifiers lose precision during character promotion

- Agents: cg-testing, cg-data-quality, cg-adversarial.
- Location: R/table_flatten.R:152,374.
- Tag: manual.
- Distinct doubles such as 1.234567890123456 and 1.234567890123457 both become
  the same string through as.character when mixed with a character code.
  Reviewers reproduced within-survey and cross-survey loss, including the
  endpoint. This affects code identifiers, not demonstrated welfare estimates.
- Fix: agree a round-trip-safe numeric-to-character representation and use it
  consistently in both paths, with exact distinctness/round-trip tests.
- Severity consolidated to P1 rather than P0: silent identifier corruption is
  critical, but observed only in crafted boundary probes, not actual survey
  results. No claim of real-data estimate corruption.

## P2 - Important

### P2.1: Original scalar field structure is erased before validation

- Agents: cg-testing, cg-architecture, cg-data-quality, cg-adversarial,
  cg-learnings-researcher.
- Location: R/table_flatten.R:286-310.
- Tag: manual.
- Recursive unlist accepts named objects and arrays such as list(1, NULL) as
  scalar codes. Dollar lookup also partially matches codeExtra/labelExtra.
  Reviewer probes and endpoint probes confirm malformed input is accepted.
- Fix: exact field lookup; validate shape/cardinality before coercion; explicitly
  decide whether singleton wrappers are supported; require HTTP 400 for invalid
  structures. No demonstrated privilege or security exploit.

### P2.2: Scalar string-code normalization creates substantial latency

- Agent: cg-performance.
- Location: R/table_flatten.R:337-349.
- Tag: manual.
- Reviewer benchmark with 10,000 cells and four dimensions measured 6.31 s
  versus 0.30 s for HEAD; 40,000 cells measured 24.98 s versus 0.42 s. Input
  payloads were 1.71 and 6.83 MiB, within the endpoint cap. These were generated
  benchmark payloads, not real survey output; timings are environment-specific.
- Fix: batch character normalization/classification, reuse parsed values, then
  verify exact code semantics and benchmark numeric/string/missing cases.

### P2.3: New code coercion branches lack direct regression coverage

- Agents: cg-code-quality, cg-testing, cg-architecture, cg-performance,
  cg-learnings-researcher.
- Location: tests/testthat/test-table-response.R:541-568,600-648.
- Tag: safe_auto.
- Existing stacking tests use identical types. Cover integer/double/character
  and all-missing combinations in both survey orders, exact values, types,
  missingness, NR and row order. Add explicit duplicate-name diagnostic tests.

### P2.4: Real-data test clears package configuration instead of restoring it

- Agent: cg-reproducibility.
- Location: tests/testthat/test-api-table-download.R:97-101.
- Tag: safe_auto.
- Cleanup resets fields to NULL, losing the caller's configuration; cleanup is
  registered after setters, so partial setup failures also escape restoration.
- Fix: snapshot affected fields and register restoration before setters.

### P2.5: Real-data test depends on ambient release and registry

- Agent: cg-reproducibility.
- Location: tests/testthat/test-api-table-download.R:89-108,131-134.
- Tag: manual.
- Only manifest/Arrow paths are established; requests omit release and depend
  on ambient registry. A changing current release can invalidate expected
  category/NR assertions despite available data.
- Fix: select an explicit real release, validate matching registry/survey
  availability, pass it to both requests and restore any changed registry state.

### P2.6: Migration and storage-type documentation is incomplete

- Agents: cg-documentation, cg-architecture.
- Location: NEWS.md:19; docs/api-contract.md:264-268;
  R/table_flatten.R:31-35; man/flatten_table_response.Rd:35-39.
- Tag: safe_auto.
- Explicitly announce removal of old label-only columns in both formats.
  Document integer range, per-survey inference and promotion, missing-code
  rules, and CSV reader inference versus RDS stored types. Qualify BOM detection
  as assistance rather than a universal spreadsheet guarantee.

### P2.7: Active/generated name collision check is absent

- Agents: cg-testing, cg-architecture.
- Location: R/table_flatten.R:441-445.
- Tag: manual.
- Active variables gender and gender_code pass although R4 prohibits overlap
  between active and generated names. Actual exported columns remain distinct;
  this is a plan-conformance issue, not demonstrated column overwrite.
- Fix: enforce R4 or explicitly revise that namespace restriction.

### P2.8: Requested example CSVs can enter package builds

- Agent: cg-version-control.
- Location: .Rbuildignore; example-current-table.csv:1,
  example-analysis-table.csv:1, example-current-table-with-NR.csv:1.
- Tag: safe_auto.
- These user-requested root-level files are not excluded from source packages;
  Git untracked status does not exclude them from R package building.
- Fix: narrowly exclude these three names from package builds; retain files for
  the user. Do not infer sensitive microdata or delete comparison artifacts.

### P2.9: Approved coercion policy conflicts with lexical identifier preservation

- Agents: cg-data-quality, cg-adversarial; clarified by cg-testing.
- Location: R/table_flatten.R:295-297,337-349; plan R2 and step 1.
- Tag: manual.
- Character codes "001" and "1" both become integer 1; literal "NA" and
  "null" become missing. Probes reproduce this, but the approved plan explicitly
  specifies these transformations and the upstream serializer also normalizes
  codes. This is a policy conflict, not an unapproved implementation regression.
- Decision: keep documented canonical normalization or preserve exact supplied
  strings. If changing policy, scope the download boundary separately from
  upstream serializer normalization. No claim these codes occur in real data.

### P2.10: Full-suite completion gate remains unresolved

- Agents: cg-version-control, cg-testing, cg-reproducibility.
- Location: .cg-docs/work-reports/2026-12-14-table-download-covariate-codes-and-labels.md.
- Tag: advisory.
- Existing evidence: unfiltered run has 3 failed assertions and 1 error outside
  changed download paths; no clean pre-change baseline proves their origin.
- Resolve or establish baseline/approve explicit exception before completion.
  Do not weaken unrelated assertions to clear the gate.

## Verified Strengths and Limits

- Stateless registry-/Arrow-free download boundary retained; codes are not
  reverse-looked-up from labels; pair ordering and NR measure preservation hold.
- .Rbuildignore already excludes .cg-docs; no finding needed for that check.
- Targeted real Angola evidence from implementation passed. Reviewers' crafted
  probes are robustness tests, never presented as actual survey observations.
- No real Excel opening or external consumer migration was verified.
- Existing missing renv.lock is contextual, not introduced here; omitted as a
  patch finding. No secrets/PII findings were established.
- No review agent edited files. Safe autofixes are applied by the orchestrator.

## Autofix Results

- Parsed 11 finding IDs; four fixed, six manual decisions remain, one advisory
  full-suite blocker remains open. No findings skipped.
- P2.3: added registry-independent mixed-storage tests in both survey orders,
  all-missing combinations, exact types/values/order/NR, and specific duplicate
  active-name/measure diagnostics. No invented survey results are presented.
- P2.4: snapshot configuration and register restoration before setters; removed
  reset-to-empty cleanup in the real-data test.
- P2.6: added explicit column migration and CSV/RDS storage caveats; corrected
  type/missing inference description in source and synchronized Rd. Rd text
  synchronization was manual to avoid unrelated generator changes in review.
- P2.8: added three exact example CSV exclusions to .Rbuildignore. Files retained
  and no Git ignore choice imposed on user-requested shareable artifacts.
- Post-autofix targeted run with configured real manifest and Arrow roots:
  37 test blocks, 433 passing assertions, zero failures/errors/skips. Includes
  real Angola household size and four-slot NR download requests.
- git diff --check passed. Full package suite not rerun after these safe fixes;
  prior full-suite blockers remain unresolved and must not be assumed cleared.
- Semantic coercion, JSON validation, performance and naming-policy findings
  were NOT auto-fixed. Approval required before implementation.

## Handoff Advisory

For fix triage, use strong code/data-boundary reasoning at high effort, especially
for identifier semantics and precision. Routine documentation/coverage follow-up
can use a lower-cost coding-capable option at medium effort. These are capability
suggestions only; availability differs by platform/date and the user chooses.
