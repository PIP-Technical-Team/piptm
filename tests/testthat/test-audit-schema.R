# Tests for piptm_audit_arrow_schema()
#
# Expected behavior source: the canonical schema contract in R/schema.R
# (required columns utf8/int32/float64; every optional dimension int32 except
# the continuous `age`/`hsize`, which are float64; welfare_* are float64).

library(data.table)
library(arrow)

# Write one survey file. `gender_as_factor` writes gender as a legacy
# dictionary<string> column; `age_as_int` writes age as int32 instead of double.
.write_audit_survey <- function(arrow_root, cc, year, wt, version, pip_id,
                                gender_as_factor = FALSE, age_as_int = FALSE) {
  dir_path <- file.path(
    arrow_root,
    paste0("country_code=", cc), paste0("surveyid_year=", year),
    paste0("welfare_type=", wt), paste0("version=", version)
  )
  dir.create(dir_path, recursive = TRUE, showWarnings = FALSE)
  n <- 6L
  gender <- rep_len(c(0L, 1L), n)
  dt <- data.table(
    country_code = cc,
    surveyid_year = as.integer(year),
    welfare_type = wt,
    version = version,
    pip_id = pip_id,
    welfare_ppp_2021_01_02 = as.numeric(seq_len(n)),
    weight = rep(1, n),
    gender = if (gender_as_factor) factor(c("female", "male")[gender + 1L]) else gender,
    age = if (age_as_int) as.integer(seq(20L, by = 5L, length.out = n)) else as.numeric(seq(20L, by = 5L, length.out = n))
  )
  arrow::write_parquet(dt, file.path(dir_path, "data.parquet"))
}

.audit_entry <- function(pip_id, cc, year, wt) {
  list(
    pip_id = pip_id, survey_id = pip_id, country_code = cc, year = year,
    welfare_type = wt, version = "v01_v01", survey_acronym = "T", module = "ALL",
    dimensions = list("gender", "age"),
    welfare_vars = list("welfare_ppp_2021_01_02"), ppp_sort = 2021L
  )
}

.activate_audit_fixture <- function(entries, env = parent.frame()) {
  arrow_root <- withr::local_tempdir(.local_envir = env)
  manifest_dir <- withr::local_tempdir(.local_envir = env)
  write_fixture_manifest_tm(manifest_dir, "20260401_TEST", entries)
  suppressMessages({
    piptm::set_manifest_dir(manifest_dir)
    piptm::set_arrow_root(arrow_root)
  })
  withr::defer(reset_piptm_env_tm(), envir = env)
  arrow_root
}

test_that("piptm_audit_arrow_schema reports nonconforming column types and unreadable surveys", {
  skip_if_not_installed("arrow")
  arrow_root <- .activate_audit_fixture(list(
    .audit_entry("AAA_2020_T_INC_ALL", "AAA", 2020L, "INC"),
    .audit_entry("BBB_2000_T_CON_ALL", "BBB", 2000L, "CON"),
    .audit_entry("CCC_2010_T_INC_ALL", "CCC", 2010L, "INC")
  ))

  # Conforming: gender int32, age float64.
  .write_audit_survey(arrow_root, "AAA", 2020L, "INC", "v01_v01", "AAA_2020_T_INC_ALL")
  # Nonconforming: gender dictionary<string>, age int32.
  .write_audit_survey(arrow_root, "BBB", 2000L, "CON", "v01_v01", "BBB_2000_T_CON_ALL",
                      gender_as_factor = TRUE, age_as_int = TRUE)
  # CCC has a manifest entry but no Parquet file on disk.

  res <- piptm::piptm_audit_arrow_schema(progress = FALSE)

  expect_s3_class(res, "data.table")
  expect_named(
    res,
    c("pip_id", "country_code", "year", "welfare_type", "version",
      "column", "found", "expected", "issue")
  )

  mism <- res[issue == "type_mismatch"]
  expect_setequal(mism$pip_id, "BBB_2000_T_CON_ALL")
  expect_setequal(mism$column, c("gender", "age"))
  # Arrow chooses the dictionary index width from the data size, so assert the
  # contract (dictionary-encoded strings instead of int32), not the index type.
  expect_match(
    mism[column == "gender", found],
    "^dictionary<values=string, indices=int[0-9]+>$"
  )
  expect_identical(mism[column == "gender", expected], "int32")
  expect_identical(mism[column == "age", found], "int32")
  expect_identical(mism[column == "age", expected], "double")

  unreadable <- res[issue == "unreadable"]
  expect_identical(unreadable$pip_id, "CCC_2010_T_INC_ALL")
  expect_true(is.na(unreadable$column))

  # The conforming survey never appears.
  expect_false("AAA_2020_T_INC_ALL" %in% res$pip_id)
})

test_that("piptm_audit_arrow_schema returns a typed zero-row table when every survey conforms", {
  skip_if_not_installed("arrow")
  arrow_root <- .activate_audit_fixture(list(
    .audit_entry("AAA_2020_T_INC_ALL", "AAA", 2020L, "INC")
  ))
  .write_audit_survey(arrow_root, "AAA", 2020L, "INC", "v01_v01", "AAA_2020_T_INC_ALL")

  res <- piptm::piptm_audit_arrow_schema(progress = FALSE)

  expect_s3_class(res, "data.table")
  expect_identical(nrow(res), 0L)
  expect_named(
    res,
    c("pip_id", "country_code", "year", "welfare_type", "version",
      "column", "found", "expected", "issue")
  )
})

test_that("piptm_audit_arrow_schema aborts with a user message when no Arrow root is configured", {
  skip_if_not_installed("arrow")
  manifest_dir <- withr::local_tempdir()
  write_fixture_manifest_tm(manifest_dir, "20260401_TEST", list(
    .audit_entry("AAA_2020_T_INC_ALL", "AAA", 2020L, "INC")
  ))
  suppressMessages(piptm::set_manifest_dir(manifest_dir))
  withr::defer(reset_piptm_env_tm())
  piptm_env <- getNamespace("piptm")$.piptm_env
  piptm_env$arrow_root <- NULL

  cnd <- tryCatch(piptm::piptm_audit_arrow_schema(progress = FALSE), error = function(e) e)
  expect_s3_class(cnd, "piptm_error")
  expect_match(piptm_user_error_message(cnd), "repository is not configured")
})
