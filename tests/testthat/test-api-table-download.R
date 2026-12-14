# Tests — POST /table/download (stateless converter; no Arrow data needed)

.dl_path <- tryCatch(
  file.path(rprojroot::find_package_root_file(), "inst", "plumber", "plumber.R"),
  error = function(e) ""
)
if (!nzchar(.dl_path) || !file.exists(.dl_path)) {
  .dl_path <- system.file("plumber", "plumber.R", package = "piptm")
}
.dl_router <- if (requireNamespace("plumber", quietly = TRUE)) {
  suppressMessages(plumber::plumb(.dl_path))
} else {
  NULL
}

.dl_req <- function(body_json) {
  raw_body <- charToRaw(body_json)
  req <- new.env(parent = emptyenv())
  req$REQUEST_METHOD <- "POST"
  req$PATH_INFO      <- "/table/download"
  req$QUERY_STRING   <- ""
  req$HTTP_ACCEPT    <- "*/*"
  req$CONTENT_TYPE   <- "application/json"
  req$HTTP_CONTENT_TYPE <- "application/json"
  req$CONTENT_LENGTH <- as.character(length(raw_body))
  req$HTTP_HOST      <- "localhost"
  req$rook.input     <- list(
    read_lines = function() body_json,
    read       = function(l = -1L) raw_body,
    rewind     = function() invisible(NULL)
  )
  req$postBody <- body_json
  req
}

# Canonical Approach C survey payload for download unit tests
.dl_data <- list(
  list(
    pip_id        = "COL_2010_ECH_INC_ALL",
    country_code  = "COL",
    surveyid_year = 2010L,
    welfare_type  = "INC",
    poverty_line  = 2.15,
    analysis_var  = "welfare",
    measures      = list("mean", "gini"),
    layout        = list(
      columns = list(
        varname    = "gender",
        label      = "Gender",
        categories = list(
          list(code = 0L, label = "Female"),
          list(code = 1L, label = "Male")
        )
      ),
      rows         = NULL,
      superColumns = NULL,
      superRows    = NULL
    ),
    cells = list(
      list(
        superRow    = NULL,
        row         = NULL,
        superColumn = NULL,
        column      = list(code = 0L, label = "Female"),
        measures    = list(mean = "4.50", gini = "45.67")
      ),
      list(
        superRow    = NULL,
        row         = NULL,
        superColumn = NULL,
        column      = list(code = 1L, label = "Male"),
        measures    = list(mean = "5.15", gini = NULL)
      )
    )
  )
)

.dl_json <- function(format, data = .dl_data) {
  jsonlite::toJSON(list(format = format, data = data), auto_unbox = TRUE, null = "null")
}

.dl_body <- function(res) {
  jsonlite::fromJSON(rawToChar(res$body), simplifyVector = TRUE)
}

test_that("CSV download marks UTF-8 and preserves real household size labels", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")
  arrow_root <- Sys.getenv("PIPTM_ARROW_ROOT", unset = "")
  manifest_dir <- Sys.getenv("PIPTM_MANIFEST_DIR", unset = "")
  skip_if(
    !nzchar(arrow_root) || !dir.exists(arrow_root) ||
      !nzchar(manifest_dir) || !dir.exists(manifest_dir),
    "Real survey data unavailable"
  )

  env <- getNamespace("piptm")$.piptm_env
  state_fields <- c("manifest_dir", "manifests", "current_release", "arrow_root",
                    "registries")
  previous_state <- mget(state_fields, envir = env, inherits = FALSE)
  withr::defer(list2env(previous_state, envir = env))
  suppressMessages({
    piptm::set_manifest_dir(manifest_dir)
    piptm::set_arrow_root(arrow_root)
  })
  release <- "20260401_TEST"
  registry_dir <- Sys.getenv("PIPTM_REGISTRY_DIR", unset = "")
  if (nzchar(registry_dir) && dir.exists(registry_dir)) {
    suppressMessages(piptm:::piptm_load_registry(registry_dir))
  }
  skip_if(!release %in% names(env$manifests) ||
            !release %in% names(env$registries),
          "Pinned real release and matching registry unavailable")
  manifest <- piptm::piptm_manifest(release = release)
  skip_if(!"AGO_2018_IDREA_CON_ALL" %in% manifest$pip_id,
          "Pinned Angola survey unavailable")

  req <- .dl_req("")
  req$REQUEST_METHOD <- "GET"
  req$PATH_INFO <- "/table"
  req$QUERY_STRING <- paste0(
    "pip_id=AGO_2018_IDREA_CON_ALL&analysis_var=welfare",
    "&measures=mean&column=hsize_group&release=", release
  )
  req$CONTENT_TYPE <- ""
  req$HTTP_CONTENT_TYPE <- ""
  table_res <- .dl_router$call(req)
  expect_equal(table_res$status, 200L)
  table_body <- table_res$body
  if (is.raw(table_body)) table_body <- rawToChar(table_body)
  table_data <- jsonlite::fromJSON(table_body, simplifyVector = FALSE)$data

  res <- .dl_router$call(.dl_req(.dl_json("csv", data = table_data)))
  expect_equal(res$status, 200L)
  expect_identical(res$body[1:3], as.raw(c(0xef, 0xbb, 0xbf)))
  csv <- data.table::fread(text = rawToChar(res$body), encoding = "UTF-8")
  expect_identical(names(csv)[1L], "pip_id")
  expect_true(all(c("hsize_group_code", "hsize_group_label") %in% names(csv)))
  expect_equal(csv$hsize_group_code, 1:4)
  expect_true(all(c("2\u20133 persons", "4\u20136 persons") %in% csv$hsize_group_label))

  # Also verify a 4-slot real-data request with NR cells preserves NR alongside all 4 <var>_code / <var>_label pairs
  req_nr <- .dl_req("")
  req_nr$REQUEST_METHOD <- "GET"
  req_nr$PATH_INFO <- "/table"
  req_nr$QUERY_STRING <- paste0(
    "pip_id=AGO_2018_IDREA_CON_ALL&analysis_var=welfare",
    "&measures=mean&column=hsize_group&row=age_group2&superRow=gender&superColumn=area",
    "&release=", release
  )
  req_nr$CONTENT_TYPE <- ""
  req_nr$HTTP_CONTENT_TYPE <- ""
  table_nr_res <- .dl_router$call(req_nr)
  expect_equal(table_nr_res$status, 200L)
  table_nr_body <- table_nr_res$body
  if (is.raw(table_nr_body)) table_nr_body <- rawToChar(table_nr_body)
  table_nr_data <- jsonlite::fromJSON(table_nr_body, simplifyVector = FALSE)$data
  expect_no_error(piptm::flatten_table_response(table_nr_data))

  res_nr <- .dl_router$call(.dl_req(.dl_json("csv", data = table_nr_data)))
  expect_equal(res_nr$status, 200L)
  csv_nr <- data.table::fread(text = rawToChar(res_nr$body), encoding = "UTF-8", colClasses = "character")
  expect_named(
    csv_nr,
    c(
      "pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line",
      "gender_code", "gender_label",
      "age_group2_code", "age_group2_label",
      "area_code", "area_label",
      "hsize_group_code", "hsize_group_label",
      "mean"
    ),
    ignore.order = FALSE
  )
  expect_true("NR" %in% csv_nr$mean)
})

test_that("/table/download rejects nonscalar fields and preserves literal codes", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")
  # Deliberate boundary mutations, not observed survey categories.
  for (bad in list(list(code = list(unexpected = 7), label = "A"),
                   list(code = list(7, NULL), label = "A"),
                   list(codeExtra = 7, labelExtra = "A"),
                   list(code = 7, label = list(list("A"))))) {
    data <- .dl_data
    data[[1L]]$cells[[1L]]$column <- bad
    res <- .dl_router$call(.dl_req(.dl_json("csv", data)))
    expect_equal(res$status, 400L)
    expect_match(res$headers[["Content-Type"]], "application/json")
  }
  for (code in c("001", "NA", "null")) {
    data <- .dl_data
    data[[1L]]$cells[[1L]]$column$code <- code
    for (format in c("csv", "rds")) {
      res <- .dl_router$call(.dl_req(.dl_json(format, data)))
      expect_equal(res$status, 200L)
      if (format == "rds") {
        path <- withr::local_tempfile(fileext = ".rds")
        writeBin(res$body, path)
        out <- readRDS(path)
      } else {
        out <- data.table::fread(text = rawToChar(res$body),
                                 colClasses = "character", na.strings = NULL)
      }
      expect_identical(out$gender_code[1L], code)
      expect_identical(out$mean[1L], "4.50")
    }
  }
})

test_that("numeric-only double category codes round-trip through CSV and RDS", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")
  # Crafted boundary identifiers, not observed survey categories. Insert exact
  # JSON numbers so test JSON formatting cannot round the request beforehand.
  codes <- c(1.234567890123456, 1.234567890123457)
  data <- .dl_data
  data[[1L]]$cells[[1L]]$column$code <- "CODE_A"
  data[[1L]]$cells[[2L]]$column$code <- "CODE_B"
  data[[1L]]$cells[[1L]]$measures$mean <- "NR"
  missing_cell <- data[[1L]]$cells[[1L]]
  missing_cell$column["code"] <- list(NULL)
  data[[1L]]$cells[[3L]] <- missing_cell
  for (format in c("csv", "rds")) {
    body <- .dl_json(format, data)
    body <- sub('"CODE_A"', sprintf("%.17g", codes[1L]), body, fixed = TRUE)
    body <- sub('"CODE_B"', sprintf("%.17g", codes[2L]), body, fixed = TRUE)
    res <- .dl_router$call(.dl_req(body))
    expect_equal(res$status, 200L)
    if (format == "csv") {
      expect_identical(res$body[1:3], as.raw(c(0xef, 0xbb, 0xbf)))
      out <- data.table::fread(text = rawToChar(res$body), colClasses = "character")
      expect_identical(as.numeric(out$gender_code[1:2]), codes)
      expect_equal(length(unique(out$gender_code[1:2])), 2L)
      expect_identical(out$gender_code[3L], "")
    } else {
      path <- withr::local_tempfile(fileext = ".rds")
      writeBin(res$body, path)
      out <- readRDS(path)
      expect_type(out$gender_code, "double")
      expect_identical(out$gender_code, c(codes, NA_real_))
    }
    expect_identical(out$mean, c("NR", "5.15", "NR"))
    expect_identical(out$gender_label, c("Female", "Male", "Female"))
  }
})

test_that("/table/download returns a Shape A CSV attachment", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  res <- .dl_router$call(.dl_req(.dl_json("csv")))
  expect_equal(res$status, 200L)
  expect_match(res$headers[["Content-Type"]], "text/csv")
  expect_match(res$headers[["Content-Disposition"]], "table\\.csv")
  df <- data.table::fread(text = rawToChar(res$body), colClasses = "character")
  expect_equal(nrow(df), 2L)
  expect_named(
    df,
    c("pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line", "gender_code", "gender_label", "mean", "gini"),
    ignore.order = FALSE
  )
  expect_equal(df$gender_code, c("0", "1"))
  expect_equal(df$gender_label, c("Female", "Male"))
  expect_equal(df$mean, c("4.50", "5.15"))
  expect_equal(df$gini, c("45.67", ""))
})

test_that("/table/download returns a readable Shape A RDS with character measures and numeric poverty_line", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  res <- .dl_router$call(.dl_req(.dl_json("rds")))
  expect_equal(res$status, 200L)
  expect_equal(res$headers[["Content-Type"]], "application/octet-stream")
  expect_match(res$headers[["Content-Disposition"]], "table\\.rds")
  tmp <- withr::local_tempfile(fileext = ".rds")
  writeBin(res$body, tmp)
  df <- readRDS(tmp)
  expect_s3_class(df, "data.frame")
  expect_equal(nrow(df), 2L)
  expect_named(
    df,
    c("pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line", "gender_code", "gender_label", "mean", "gini"),
    ignore.order = FALSE
  )
  expect_type(df$poverty_line, "double")
  expect_equal(df$poverty_line, c(2.15, 2.15))
  expect_type(df$gender_code, "integer")
  expect_equal(df$gender_code, c(0L, 1L))
  expect_type(df$gender_label, "character")
  expect_equal(df$gender_label, c("Female", "Male"))
  expect_type(df$mean, "character")
  expect_type(df$gini, "character")
  expect_equal(df$mean, c("4.50", "5.15"))
  expect_equal(df$gini[1L], "45.67")
  expect_true(is.na(df$gini[2L]))
})

test_that("/table/download rejects an unsupported format with 400", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  res <- .dl_router$call(.dl_req(.dl_json("xlsx")))
  expect_equal(res$status, 400L)
  expect_match(res$headers[["Content-Type"]], "application/json")
  payload <- .dl_body(res)
  expect_equal(payload$status, "error")
  expect_length(payload$warnings, 0L)
  expect_true(length(payload$errors) >= 1L)
})

test_that("/table/download rejects empty data with 400", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  res <- .dl_router$call(.dl_req('{"format":"csv","data":[]}'))
  expect_equal(res$status, 400L)
  expect_match(res$headers[["Content-Type"]], "application/json")
  payload <- .dl_body(res)
  expect_equal(payload$status, "error")
  expect_length(payload$warnings, 0L)
  expect_true(length(payload$errors) >= 1L)
})

test_that("/table/download rejects a missing/malformed body with 400", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  res <- .dl_router$call(.dl_req(""))
  expect_equal(res$status, 400L)
  expect_match(res$headers[["Content-Type"]], "application/json")
  payload <- .dl_body(res)
  expect_equal(payload$status, "error")
  expect_length(payload$warnings, 0L)
  expect_true(length(payload$errors) >= 1L)
})

test_that("/table/download rejects invalid or non-object JSON bodies with 400", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  bad_cases <- c("{", "[]", '"x"', '{"format":"csv"}', '{"format":"csv","data":"x"}')

  for (body_json in bad_cases) {
    res <- .dl_router$call(.dl_req(body_json))
    expect_equal(res$status, 400L)
    expect_match(res$headers[["Content-Type"]], "application/json")
    payload <- .dl_body(res)
    expect_equal(payload$status, "error")
    expect_true(length(payload$errors) >= 1L)
  }
})

test_that("/table/download defaults to CSV when format is omitted", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  res <- .dl_router$call(.dl_req(jsonlite::toJSON(list(data = .dl_data), auto_unbox = TRUE, null = "null")))
  expect_equal(res$status, 200L)
  expect_match(res$headers[["Content-Type"]], "text/csv")
  expect_match(res$headers[["Content-Disposition"]], "table\\.csv")
})

test_that("/table/download rejects oversized payloads with 413", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  req <- .dl_req(.dl_json("csv"))
  req$CONTENT_LENGTH <- as.character((25 * 1024 * 1024) + 1L)
  res <- .dl_router$call(req)

  expect_equal(res$status, 413L)
  expect_match(res$headers[["Content-Type"]], "application/json")
  payload <- .dl_body(res)
  expect_equal(payload$status, "error")
  expect_true(length(payload$errors) >= 1L)
})

test_that("/table/download preserves formatted measure strings verbatim (NR sentinel, scaled percentage)", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  nr_data <- .dl_data
  nr_data[[1L]]$measures <- list("gini", "headcount")
  nr_data[[1L]]$cells[[1L]]$measures <- list(gini = "NR", headcount = "45.67")
  nr_data[[1L]]$cells[[2L]]$measures <- list(gini = "38.12", headcount = "NR")

  res <- .dl_router$call(.dl_req(.dl_json("csv", data = nr_data)))
  expect_equal(res$status, 200L)
  df <- data.table::fread(text = rawToChar(res$body), colClasses = "character")
  expect_equal(nrow(df), 2L)
  expect_equal(df$gini, c("NR", "38.12"))
  expect_equal(df$headcount, c("45.67", "NR"))
})

test_that("/table/download round-trips the 3-covariate Approach C fixture into CSV and RDS", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  fx_path <- testthat::test_path("fixtures", "table-response-approach-c", "three_covariates_post_format.json")
  skip_if(!file.exists(fx_path), "Authoritative fixture not found")
  fx <- jsonlite::fromJSON(fx_path, simplifyVector = FALSE)

  # CSV round-trip
  res_csv <- .dl_router$call(.dl_req(.dl_json("csv", data = fx$data)))
  expect_equal(res_csv$status, 200L)
  df_csv <- data.table::fread(text = rawToChar(res_csv$body), colClasses = "character")
  expect_equal(nrow(df_csv), 20L)
  expect_named(
    df_csv,
    c(
      "pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line",
      "educat4_code", "educat4_label",
      "area_code", "area_label",
      "gender_code", "gender_label",
      "mean"
    ),
    ignore.order = FALSE
  )
  expect_equal(df_csv$educat4_code[1L], "1")
  expect_equal(df_csv$educat4_label[1L], "None")
  expect_equal(df_csv$area_code[1L], "0")
  expect_equal(df_csv$area_label[1L], "Rural")
  expect_equal(df_csv$gender_code[1L], "0")
  expect_equal(df_csv$gender_label[1L], "Female")
  expect_equal(df_csv$mean[1L], "4.50")
  expect_equal(df_csv$educat4_code[20L], "")
  expect_equal(df_csv$educat4_label[20L], "Unknown")

  # RDS round-trip
  res_rds <- .dl_router$call(.dl_req(.dl_json("rds", data = fx$data)))
  expect_equal(res_rds$status, 200L)
  tmp <- withr::local_tempfile(fileext = ".rds")
  writeBin(res_rds$body, tmp)
  df_rds <- readRDS(tmp)
  expect_equal(nrow(df_rds), 20L)
  expect_equal(df_rds$mean[20L], "10.87")
  expect_true(is.na(df_rds$educat4_code[20L]))
  expect_equal(df_rds$educat4_label[20L], "Unknown")
})

test_that("/table/download rejects legacy flat-row payloads with 400 (never 500)", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  legacy_payload <- list(
    format = "csv",
    data = list(
      list(pip_id = "COL_2010_ECH_INC_ALL", measure = "mean", value = "4.50", poverty_line = NULL)
    )
  )

  res <- .dl_router$call(.dl_req(jsonlite::toJSON(legacy_payload, auto_unbox = TRUE, null = "null")))
  expect_equal(res$status, 400L)
  expect_match(res$headers[["Content-Type"]], "application/json")
  payload <- .dl_body(res)
  expect_equal(payload$status, "error")
  expect_identical(unlist(payload$errors), piptm:::.PIPTM_DOWNLOAD_PAYLOAD_USER_ERROR)
  expect_false(any(grepl("Approach C", unlist(payload$errors))))
})

test_that("/table/download exports national (no-slot) and multi-survey Approach C payloads and is deterministic", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  nat_fx <- jsonlite::fromJSON(
    testthat::test_path("fixtures", "table-slot-baseline", "national.json"),
    simplifyVector = FALSE
  )

  # Repeat calls produce byte-identical CSV output
  res1 <- .dl_router$call(.dl_req(.dl_json("csv", data = nat_fx$data)))
  res2 <- .dl_router$call(.dl_req(.dl_json("csv", data = nat_fx$data)))
  expect_equal(res1$status, 200L)
  expect_identical(rawToChar(res1$body), rawToChar(res2$body))

  df_nat <- data.table::fread(text = rawToChar(res1$body), colClasses = "character")
  expect_equal(nrow(df_nat), 1L)
  expect_named(
    df_nat,
    c("pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line", "mean"),
    ignore.order = FALSE
  )
  expect_equal(df_nat$mean, "5.50")

  # Multi-survey payload (stacking 2 surveys)
  s1 <- .dl_data[[1L]]
  s2 <- .dl_data[[1L]]
  s2$pip_id <- "PER_2012_ENAHO_INC_ALL"
  s2$country_code <- "PER"
  s2$surveyid_year <- 2012L

  res_multi <- .dl_router$call(.dl_req(.dl_json("csv", data = list(s1, s2))))
  expect_equal(res_multi$status, 200L)
  df_multi <- data.table::fread(text = rawToChar(res_multi$body), colClasses = "character")
  expect_equal(nrow(df_multi), 4L)
  expect_equal(df_multi$pip_id, c("COL_2010_ECH_INC_ALL", "COL_2010_ECH_INC_ALL", "PER_2012_ENAHO_INC_ALL", "PER_2012_ENAHO_INC_ALL"))
})

test_that("/table/download rejects malformed survey/layout/cell objects and mismatched multi-survey schemas with 400", {
  skip_if_not_installed("plumber")
  skip_if(is.null(.dl_router), "Router could not be created")

  # Missing `cells`
  bad_no_cells <- .dl_data
  bad_no_cells[[1L]]$cells <- list()
  res1 <- .dl_router$call(.dl_req(.dl_json("csv", data = bad_no_cells)))
  expect_equal(res1$status, 400L)
  expect_match(res1$headers[["Content-Type"]], "application/json")
  payload1 <- .dl_body(res1)
  expect_equal(payload1$status, "error")
  expect_true(length(payload1$errors) >= 1L)

  # Missing `layout`
  bad_no_layout <- .dl_data
  bad_no_layout[[1L]]$layout <- NULL
  res2 <- .dl_router$call(.dl_req(.dl_json("csv", data = bad_no_layout)))
  expect_equal(res2$status, 400L)
  expect_match(res2$headers[["Content-Type"]], "application/json")
  payload2 <- .dl_body(res2)
  expect_equal(payload2$status, "error")
  expect_true(length(payload2$errors) >= 1L)

  # Multi-survey with mismatched measures
  s1 <- .dl_data[[1L]]
  s2 <- .dl_data[[1L]]
  s2$pip_id <- "PER_2012_ENAHO_INC_ALL"
  s2$measures <- list("mean")
  res3 <- .dl_router$call(.dl_req(.dl_json("csv", data = list(s1, s2))))
  expect_equal(res3$status, 400L)
  expect_match(res3$headers[["Content-Type"]], "application/json")
  payload3 <- .dl_body(res3)
  expect_equal(payload3$status, "error")
  expect_true(length(payload3$errors) >= 1L)
})
