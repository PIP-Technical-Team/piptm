# Shared fixture builders for {piptm} tests
#
# Loaded automatically by testthat before any test file. Provides canonical,
# single-source-of-truth helpers for writing Parquet fixtures and manifest
# JSON files used across test-load-data.R and test-table-maker.R.
#
# If the manifest schema gains a new required field, update write_fixture_parquet_tm
# and write_fixture_manifest_tm here — one change covers all test files.

library(data.table)
library(arrow)
library(jsonlite)

# ---------------------------------------------------------------------------
# write_fixture_parquet_tm()
# ---------------------------------------------------------------------------

#' Write one Parquet fixture file into a 4-level Hive partition tree.
#'
#' The more flexible variant used by table_maker tests: supports optional
#' `welfare` / `weight` vectors and additional dimension columns.
#'
#' @return Invisibly returns `pip_id`.
write_fixture_parquet_tm <- function(arrow_root,
                                     country_code,
                                     year,
                                     welfare_type,
                                     version,
                                     pip_id,
                                     survey_acronym = NULL,
                                     n_rows  = 10L,
                                     welfare = NULL,
                                     weight  = NULL,
                                     extra_cols = character(0L)) {

  dir_path <- file.path(
    arrow_root,
    paste0("country_code=",  country_code),
    paste0("surveyid_year=", year),
    paste0("welfare_type=",  welfare_type),
    paste0("version=",       version)
  )
  dir.create(dir_path, recursive = TRUE, showWarnings = FALSE)

  if (is.null(welfare)) welfare <- seq(1, by = 1, length.out = n_rows)
  if (is.null(weight))  weight  <- rep(1.0, n_rows)

  dt <- data.table(
    country_code   = country_code,
    surveyid_year  = as.integer(year),
    welfare_type   = welfare_type,
    version        = version,
    pip_id         = pip_id,
    welfare_ppp_2021_01_02 = as.numeric(welfare),
    weight         = as.numeric(weight)
  )

  for (col in extra_cols) {
    if (col == "gender") dt[, gender := factor(
      rep_len(c("male", "female"), n_rows), levels = c("male", "female"))]
    if (col == "area")   dt[, area   := factor(
      rep(c("urban", "urban", "rural", "rural"), length.out = n_rows),
      levels = c("urban", "rural"))]
    if (col == "age")    dt[, age    := as.integer(seq(10L, by = 10L, length.out = n_rows))]
    if (col == "educat4") dt[, educat4 := factor(
      rep_len(c("Primary", "Secondary", "Tertiary (complete or incomplete)", "No education"), n_rows))]
  }

  arrow::write_parquet(dt, file.path(dir_path, "data.parquet"))
  invisible(pip_id)
}

# ---------------------------------------------------------------------------
# write_fixture_manifest_tm()
# ---------------------------------------------------------------------------

#' Write a fixture manifest JSON for table_maker tests.
#'
#' @return Invisibly returns the path to the written manifest file.
write_fixture_manifest_tm <- function(manifest_dir, release, entries,
                                      set_current = TRUE) {
  manifest <- list(
    release      = release,
    generated_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
    entries      = entries
  )
  fname <- file.path(manifest_dir, paste0("manifest_", release, ".json"))
  jsonlite::write_json(manifest, fname, auto_unbox = TRUE, pretty = TRUE)
  if (set_current) {
    jsonlite::write_json(
      list(current_release = release),
      file.path(manifest_dir, "current_release.json"),
      auto_unbox = TRUE
    )
  }
  invisible(fname)
}

# ---------------------------------------------------------------------------
# reset_piptm_env_tm()
# ---------------------------------------------------------------------------

#' Reset `.piptm_env` to a clean state between fixture-based tests.
#'
#' Clears `arrow_root`, `manifest_dir`, `manifests`, and `current_release`.
#' Several test files previously carried their own byte-identical copy of
#' this reset logic (`reset_piptm_env_sup`, `reset_piptm_env_v2`,
#' `.reset_piptm_env`); those names are kept as thin aliases for this shared
#' implementation so existing `withr::defer(...)` call sites are unaffected.
#'
#' @return Invisibly returns `NULL`.
reset_piptm_env_tm <- function() {
  env <- getNamespace("piptm")$.piptm_env
  env$arrow_root      <- NULL
  env$manifest_dir    <- NULL
  env$manifests       <- list()
  env$current_release <- NULL
  invisible(NULL)
}

# ---------------------------------------------------------------------------
# write_fixture_nr_masking_survey()
# ---------------------------------------------------------------------------

#' Write the shared "two-weight-group TST survey" NR-masking fixture.
#'
#' A single survey (`TST_2020_ECH_INC_ALL`) with one tiny-weight `gender`
#' group and one large-weight `gender` group, used across multiple test
#' files to exercise `pop_share_threshold` masking: the tiny-weight group's
#' population share falls well below any reasonable threshold while the
#' large-weight group's does not.
#'
#' gender = 0: 10 rows x weight 0.01  -> total weight ~= 0.10
#' gender = 1: 10 rows x weight 1000  -> total weight = 10000
#' gender=0 pop_share ~= 0.001% (well below the default 0.1% threshold)
#' gender=1 pop_share ~= 99.999%
#'
#' Writes both the Parquet data file and the fixture manifest; does not set
#' `manifest_dir`/`arrow_root` on `.piptm_env` (callers activate explicitly).
#'
#' @param tmp_arrow Directory to receive the Hive-partitioned Parquet file.
#' @param tmp_manifest Directory to receive the fixture manifest JSON.
#' @param n Integer row count (default `20L`), split evenly between the two
#'   `gender` groups via `rep_len()`.
#'
#' @return Invisibly returns `NULL`.
write_fixture_nr_masking_survey <- function(tmp_arrow, tmp_manifest, n = 20L) {
  dt_raw <- data.table(
    country_code           = "TST",
    surveyid_year          = 2020L,
    welfare_type           = "INC",
    version                = "v01_v01",
    pip_id                 = "TST_2020_ECH_INC_ALL",
    welfare_ppp_2021_01_02 = seq(1, by = 0.5, length.out = n),
    weight                 = rep_len(c(0.01, 1000), n),
    gender                 = rep_len(c(0L, 1L), n),
    target                 = rep_len(c(1L, 0L), n)
  )

  dir_path <- file.path(
    tmp_arrow,
    "country_code=TST",
    "surveyid_year=2020",
    "welfare_type=INC",
    "version=v01_v01"
  )
  dir.create(dir_path, recursive = TRUE, showWarnings = FALSE)
  arrow::write_parquet(dt_raw, file.path(dir_path, "data.parquet"))

  entries <- list(list(
    pip_id         = "TST_2020_ECH_INC_ALL",
    survey_id      = "S1",
    country_code   = "TST",
    year           = 2020L,
    welfare_type   = "INC",
    version        = "v01_v01",
    survey_acronym = "ECH",
    module         = "ALL",
    dimensions     = list("gender"),
    welfare_vars   = list("welfare_ppp_2021_01_02"),
    ppp_sort       = 2021L
  ))
  write_fixture_manifest_tm(tmp_manifest, "20260401_TEST", entries)

  invisible(NULL)
}

# ---------------------------------------------------------------------------
# activate_test_registry()
# ---------------------------------------------------------------------------

#' Activate a minimal variable registry for tests
#'
#' Seeds `.piptm_env$registries[[release]]` with analysis variables and
#' common covariates used across tests (`gender`, `area`, `age`, `wquintile`).
#' Also sets `.piptm_env$current_release` to `release`.
#'
#' @param release Character scalar release ID. If `NULL`, uses current release
#'   when available, otherwise falls back to `"TEST_RELEASE"`.
#' @param .local_envir Environment used by `withr::defer()` for restoration.
#'
#' @return Invisibly returns the activated release ID.
activate_test_registry <- function(release = NULL, .local_envir = parent.frame()) {
  env <- get(".piptm_env", envir = asNamespace("piptm"))

  if (is.null(release)) {
    if (!is.null(env$current_release) && nzchar(env$current_release)) {
      release <- env$current_release
    } else {
      release <- "TEST_RELEASE"
    }
  }

  old_reg <- env$registries
  old_rel <- env$current_release

  registry <- list(
    welfare = list(
      varname = "welfare",
      ui_label = "Welfare",
      tm_type = "welfare",
      roles = c("analysis_var"),
      stat_groups = c("summary_statistics", "inequality"),
      n_categories = NULL,
      categories = NULL
    ),
    pov_status = list(
      varname = "pov_status",
      ui_label = "Poverty status",
      tm_type = "poverty",
      roles = c("analysis_var", "covariate"),
      stat_groups = c("poverty"),
      n_categories = 2L,
      categories = list(
        list(code = "0", label = "Non-poor"),
        list(code = "1", label = "Poor")
      )
    ),
    gender = list(
      varname = "gender",
      ui_label = "Gender",
      tm_type = "categorical",
      roles = c("covariate", "filter"),
      stat_groups = character(0L),
      n_categories = 2L,
      categories = list(
        list(code = "male", label = "Male"),
        list(code = "female", label = "Female")
      )
    ),
    area = list(
      varname = "area",
      ui_label = "Area",
      tm_type = "categorical",
      roles = c("covariate", "filter"),
      stat_groups = character(0L),
      n_categories = 2L,
      categories = list(
        list(code = "urban", label = "Urban"),
        list(code = "rural", label = "Rural")
      )
    ),
    age = list(
      varname = "age",
      ui_label = "Age",
      tm_type = "continuous",
      roles = c("covariate", "filter"),
      stat_groups = character(0L),
      n_categories = NULL,
      categories = NULL
    ),
    wquintile = list(
      varname = "wquintile",
      ui_label = "Welfare quintile",
      tm_type = "categorical",
      roles = c("covariate", "filter"),
      stat_groups = character(0L),
      n_categories = 5L,
      categories = list(
        list(code = "1", label = "Q1"),
        list(code = "2", label = "Q2"),
        list(code = "3", label = "Q3"),
        list(code = "4", label = "Q4"),
        list(code = "5", label = "Q5")
      )
    ),
    measure_spec = list(
      summary_stats = list(
        label = "Summary Statistics",
        measures = list(
          mean   = list(label = "Mean"),
          median = list(label = "Median")
        )
      ),
      poverty = list(
        label = "Poverty",
        measures = list(
          headcount = list(label = "Headcount")
        )
      )
    )
  )

  if (is.null(env$registries)) {
    env$registries <- list()
  }
  env$registries[[release]] <- registry
  env$current_release <- release

  withr::defer({
    env$registries <- old_reg
    env$current_release <- old_rel
  }, envir = .local_envir)

  invisible(release)
}

# Shared single-survey fixture builder for COL_2010_ECH_INC_ALL
activate_single_col_survey_fixture <- function(release = "20260206_DESC_TEST",
                                               .local_envir = parent.frame()) {
  tmp_arrow    <- withr::local_tempdir(.local_envir = .local_envir)
  tmp_manifest <- withr::local_tempdir(.local_envir = .local_envir)

  dir_path <- file.path(
    tmp_arrow,
    "country_code=COL",
    "surveyid_year=2010",
    "welfare_type=INC",
    "version=v01_v01"
  )
  dir.create(dir_path, recursive = TRUE, showWarnings = FALSE)
  n_rows <- 10L
  dt <- data.table::data.table(
    country_code = rep("COL", n_rows),
    surveyid_year = rep(2010L, n_rows),
    welfare_type = rep("INC", n_rows),
    version = rep("v01_v01", n_rows),
    pip_id = rep("COL_2010_ECH_INC_ALL", n_rows),
    survey_acronym = rep("ECH", n_rows),
    welfare_ppp_2021_01_02 = as.numeric(seq_len(n_rows)),
    weight = rep(1.0, n_rows),
    gender = factor(rep_len(c("male", "female"), n_rows), levels = c("male", "female"))
  )
  arrow::write_parquet(dt, file.path(dir_path, "data.parquet"))

  entries <- list(list(
    pip_id = "COL_2010_ECH_INC_ALL", survey_id = "S1",
    country_code = "COL", country_name = "Colombia",
    region_code = "LCN", region_name = "Latin America & Caribbean",
    year = 2010L, welfare_type = "INC",
    version = "v01_v01", survey_acronym = "ECH", module = "ALL",
    dimensions = list("gender"),
    welfare_vars = list("welfare_ppp_2021_01_02"), ppp_sort = 2021L
  ))
  manifest <- list(
    release = release,
    generated_at = "2026-01-01T00:00:00Z",
    entries = entries
  )
  jsonlite::write_json(
    manifest,
    file.path(tmp_manifest, paste0("manifest_", release, ".json")),
    auto_unbox = TRUE
  )
  jsonlite::write_json(
    list(current_release = release),
    file.path(tmp_manifest, "current_release.json"),
    auto_unbox = TRUE
  )

  suppressMessages({
    piptm::set_manifest_dir(tmp_manifest)
    piptm::set_arrow_root(tmp_arrow)
  })
  activate_test_registry(release, .local_envir = .local_envir)
  withr::defer(reset_piptm_env_tm(), envir = .local_envir)

  invisible(list(arrow_root = tmp_arrow, manifest_dir = tmp_manifest, release = release))
}
