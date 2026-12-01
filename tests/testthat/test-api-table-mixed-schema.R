# Regression tests: /table must report a specific, user-facing error when a
# survey's dimension column is stored with a different Arrow type than the
# other selected surveys (int32 codes vs legacy dictionary-encoded strings,
# e.g. STP_2000_IOF_CON_ALL in release 20260401_TEST), instead of the generic
# "Something went wrong processing this request." message.
#
# Expected behavior source: user requirement -- the failure must tell the user
# which survey cannot be used. The underlying data defect (legacy schema) is
# fixed by regenerating the file upstream in {pipdata}; this guard makes any
# future occurrence diagnosable.

library(data.table)
library(jsonlite)

.make_mixed_schema_request <- function(query) {
  parts <- unlist(lapply(names(query), function(key) {
    paste0(
      utils::URLencode(key, reserved = TRUE), "=",
      vapply(query[[key]], utils::URLencode, character(1L), reserved = TRUE)
    )
  }))

  request <- new.env(parent = emptyenv())
  request$REQUEST_METHOD <- "GET"
  request$PATH_INFO <- "/table"
  request$QUERY_STRING <- paste(parts, collapse = "&")
  request$HTTP_ACCEPT <- "application/json"
  request$CONTENT_TYPE <- ""
  request$CONTENT_LENGTH <- "0"
  request$HTTP_HOST <- "localhost"
  request$rook.input <- list(
    read_lines = function() "",
    read = function(l = -1L) raw(0L),
    rewind = function() invisible(NULL)
  )
  request
}

# Write a survey whose `gender` column is stored as plain int32 codes
# (the current pipeline schema used by almost every survey in the repository).
.write_int32_gender_survey <- function(arrow_root, country_code, year, pip_id) {
  dir_path <- file.path(
    arrow_root,
    paste0("country_code=", country_code),
    paste0("surveyid_year=", year),
    "welfare_type=INC",
    "version=v01_v01"
  )
  dir.create(dir_path, recursive = TRUE, showWarnings = FALSE)
  n <- 10L
  dt <- data.table(
    country_code = country_code,
    surveyid_year = as.integer(year),
    welfare_type = "INC",
    version = "v01_v01",
    pip_id = pip_id,
    welfare_ppp_2021_01_02 = as.numeric(seq_len(n)),
    weight = rep(1, n),
    gender = rep_len(c(0L, 1L), n)
  )
  arrow::write_parquet(dt, file.path(dir_path, "data.parquet"))
}

# Build a PAN (int32 gender) + STP (legacy dictionary-string gender) fixture,
# activate it, and return a router. Cleanup is deferred to `env`.
.setup_mixed_schema_fixture <- function(env = parent.frame()) {
  arrow_root <- withr::local_tempdir(.local_envir = env)
  manifest_dir <- withr::local_tempdir(.local_envir = env)

  .write_int32_gender_survey(arrow_root, "PAN", 2008L, "PAN_2008_EH_INC_ALL")
  write_fixture_parquet_tm(
    arrow_root = arrow_root,
    country_code = "STP",
    year = 2000L,
    welfare_type = "INC",
    version = "v01_v01",
    pip_id = "STP_2000_IOF_INC_ALL",
    extra_cols = "gender"
  )

  entry <- function(pip_id, cc, name, yr, acr) {
    list(
      pip_id = pip_id, survey_id = pip_id, country_code = cc,
      country_name = name, year = yr, welfare_type = "INC",
      version = "v01_v01", survey_acronym = acr, module = "ALL",
      dimensions = list("gender"),
      welfare_vars = list("welfare_ppp_2021_01_02"), ppp_sort = 2021L
    )
  }
  write_fixture_manifest_tm(
    manifest_dir, "20260401_TEST",
    list(
      entry("PAN_2008_EH_INC_ALL", "PAN", "Panama", 2008L, "EH"),
      entry("STP_2000_IOF_INC_ALL", "STP", "S\u00e3o Tom\u00e9 and Pr\u00edncipe", 2000L, "IOF")
    )
  )

  piptm::set_manifest_dir(manifest_dir)
  piptm::set_arrow_root(arrow_root)
  withr::defer(reset_piptm_env_tm(), envir = env)

  router_path <- file.path(
    rprojroot::find_package_root_file(), "inst", "plumber", "plumber.R"
  )
  suppressMessages(plumber::plumb(router_path))
}

.call_table <- function(router, query) {
  response <- router$call(.make_mixed_schema_request(query))
  body <- response$body
  if (is.raw(body)) body <- rawToChar(body)
  list(
    status = response$status,
    parsed = jsonlite::fromJSON(body, simplifyVector = TRUE)
  )
}

test_that("GET /table names the survey whose dimension storage type conflicts with the other selected surveys", {
  skip_if_not_installed("arrow")
  skip_if_not_installed("plumber")
  router <- .setup_mixed_schema_fixture()

  out <- .call_table(router, list(
    analysis_var = "welfare",
    pip_id = c("PAN_2008_EH_INC_ALL", "STP_2000_IOF_INC_ALL"),
    column = "gender",
    measures = "mean",
    pop_share_threshold = ""
  ))

  expect_equal(out$status, 422L)
  expect_equal(out$parsed$status, "error")
  expect_identical(
    unlist(out$parsed$errors),
    paste0(
      "Survey STP_2000_IOF_INC_ALL could not be combined with the other ",
      "selected surveys because its Gender data is stored in a different ",
      "format. Please remove it from your selection and try again."
    )
  )
})

test_that("GET /table names the survey when a sample filter cannot be applied to its legacy-typed column", {
  skip_if_not_installed("arrow")
  skip_if_not_installed("plumber")
  router <- .setup_mixed_schema_fixture()

  out <- .call_table(router, list(
    analysis_var = "welfare",
    pip_id = "STP_2000_IOF_INC_ALL",
    measures = "mean",
    filter_base = '{"gender":[1]}',
    pop_share_threshold = ""
  ))

  expect_equal(out$status, 422L)
  expect_equal(out$parsed$status, "error")
  expect_identical(
    unlist(out$parsed$errors),
    paste0(
      "Survey STP_2000_IOF_INC_ALL stores its Gender data in a format that ",
      "cannot be filtered. Remove the filter or choose a different survey."
    )
  )
})
