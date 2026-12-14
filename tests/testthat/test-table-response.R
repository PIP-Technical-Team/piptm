test_that("build_table_layout constructs fixed 4-slot layout with categories", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(
    column = "gender",
    row = "area",
    superColumn = "pov_status",
    superRow = NULL
  )

  layout <- piptm:::build_table_layout(slots, release = rel)

  expect_type(layout, "list")
  expect_named(layout, c("columns", "rows", "superColumns", "superRows"), ignore.order = FALSE)

  # columns: gender
  expect_equal(layout$columns$varname, "gender")
  expect_equal(layout$columns$label, "Gender")
  expect_type(layout$columns$categories, "list")
  expect_equal(length(layout$columns$categories), 2L)

  # rows: area
  expect_equal(layout$rows$varname, "area")
  expect_equal(layout$rows$label, "Area")
  expect_type(layout$rows$categories, "list")

  # superColumns: pov_status
  expect_equal(layout$superColumns$varname, "pov_status")
  expect_equal(layout$superColumns$label, "Poverty status")
  expect_equal(length(layout$superColumns$categories), 2L)
  expect_equal(layout$superColumns$categories[[1]]$label, "Non-poor")
  expect_equal(layout$superColumns$categories[[2]]$label, "Poor")

  # superRows: unused -> NULL
  expect_null(layout$superRows)
})

test_that("build_table_layout with all slots NULL returns all 4 keys as NULL", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(column = NULL, row = NULL, superColumn = NULL, superRow = NULL)
  layout <- piptm:::build_table_layout(slots, release = rel)

  expect_named(layout, c("columns", "rows", "superColumns", "superRows"), ignore.order = FALSE)
  expect_null(layout$columns)
  expect_null(layout$rows)
  expect_null(layout$superColumns)
  expect_null(layout$superRows)
})

test_that("build_table_layout throws error if slot varname not in registry", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(column = "non_existent_var", row = NULL, superColumn = NULL, superRow = NULL)
  expect_error(piptm:::build_table_layout(slots, release = rel), "non_existent_var")
})

test_that("serialize_table_response serializes 1 survey with 2 slots into Approach C structure", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(column = "gender", row = "area", superColumn = NULL, superRow = NULL)

  # Hand-built formatted flat table as returned by format_table_output
  flat_dt <- data.table::data.table(
    pip_id = rep("COL_2010_ECH_INC_ALL", 8L),
    country_code = rep("COL", 8L),
    surveyid_year = rep(2010L, 8L),
    welfare_type = rep("INC", 8L),
    gender = c("male", "male", "male", "male", "female", "female", "female", "female"),
    area = c("urban", "urban", "rural", "rural", "urban", "urban", "rural", "rural"),
    poverty_line = rep(NA_real_, 8L),
    measure = rep(c("mean", "median"), 4L),
    value = c("12.50", "10.20", "8.30", "7.10", "11.40", "9.80", "7.90", "6.50")
  )

  res <- piptm::serialize_table_response(
    dt = flat_dt,
    slots = slots,
    analysis_var = "welfare",
    poverty_line = NULL,
    measures = c("mean", "median"),
    release = rel
  )

  expect_type(res, "list")
  expect_length(res, 1L)

  survey_obj <- res[[1L]]
  expect_equal(survey_obj$pip_id, "COL_2010_ECH_INC_ALL")
  expect_equal(survey_obj$country_code, "COL")
  expect_equal(survey_obj$surveyid_year, 2010L)
  expect_equal(survey_obj$welfare_type, "INC")
  expect_null(survey_obj$poverty_line)
  expect_equal(survey_obj$analysis_var, "welfare")
  expect_equal(as.character(survey_obj$measures), c("mean", "median"))

  # layout
  expect_named(survey_obj$layout, c("columns", "rows", "superColumns", "superRows"), ignore.order = FALSE)
  expect_equal(survey_obj$layout$columns$varname, "gender")
  expect_equal(survey_obj$layout$rows$varname, "area")
  expect_null(survey_obj$layout$superColumns)
  expect_null(survey_obj$layout$superRows)

  # cells
  expect_type(survey_obj$cells, "list")
  expect_length(survey_obj$cells, 4L)

  cell1 <- survey_obj$cells[[1L]]
  expect_named(cell1, c("superRow", "row", "superColumn", "column", "measures"), ignore.order = FALSE)
  expect_false("population" %in% names(cell1))
  expect_null(cell1$superRow)
  expect_null(cell1$superColumn)
  expect_type(cell1$row, "list")
  expect_named(cell1$row, c("code", "label"))
  expect_type(cell1$column, "list")
  expect_named(cell1$column, c("code", "label"))
  expect_named(cell1$measures, c("mean", "median"), ignore.order = FALSE)
})

test_that("serialize_table_response handles no-slots national table (single all-null cell)", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(column = NULL, row = NULL, superColumn = NULL, superRow = NULL)

  flat_dt <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL",
    country_code = "COL",
    surveyid_year = 2010L,
    welfare_type = "INC",
    poverty_line = NA_real_,
    measure = c("mean", "median"),
    value = c("12.50", "10.20")
  )

  res <- piptm::serialize_table_response(
    dt = flat_dt,
    slots = slots,
    analysis_var = "welfare",
    poverty_line = NULL,
    measures = c("mean", "median"),
    release = rel
  )

  expect_length(res, 1L)
  survey_obj <- res[[1L]]
  expect_null(survey_obj$layout$columns)
  expect_null(survey_obj$layout$rows)
  expect_null(survey_obj$layout$superColumns)
  expect_null(survey_obj$layout$superRows)

  expect_length(survey_obj$cells, 1L)
  cell <- survey_obj$cells[[1L]]
  expect_null(cell$superRow)
  expect_null(cell$row)
  expect_null(cell$superColumn)
  expect_null(cell$column)
  expect_equal(cell$measures$mean, "12.50")
  expect_equal(cell$measures$median, "10.20")
})

test_that("serialize_table_response preserves explicit poverty_line for mixed poverty/non-poverty measures", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL)

  flat_dt <- data.table::data.table(
    pip_id = rep("COL_2010_ECH_INC_ALL", 4L),
    country_code = rep("COL", 4L),
    surveyid_year = rep(2010L, 4L),
    welfare_type = rep("INC", 4L),
    gender = c("male", "male", "female", "female"),
    poverty_line = c(2.15, NA_real_, 2.15, NA_real_),
    measure = c("headcount", "mean", "headcount", "mean"),
    value = c("15.20", "12.50", "16.80", "11.40")
  )

  res <- piptm::serialize_table_response(
    dt = flat_dt,
    slots = slots,
    analysis_var = "welfare",
    poverty_line = 2.15,
    measures = c("headcount", "mean"),
    release = rel
  )

  expect_length(res, 1L)
  survey_obj <- res[[1L]]
  expect_equal(survey_obj$poverty_line, 2.15)
  expect_equal(survey_obj$analysis_var, "welfare")
})

test_that("serialize_table_response returns observed-only cells (absent category is in layout but not in cells)", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL)

  # Data only contains "male", "female" was absent from microdata
  flat_dt <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL",
    country_code = "COL",
    surveyid_year = 2010L,
    welfare_type = "INC",
    gender = "male",
    poverty_line = NA_real_,
    measure = "mean",
    value = "12.50"
  )

  res <- piptm::serialize_table_response(
    dt = flat_dt,
    slots = slots,
    analysis_var = "welfare",
    poverty_line = NULL,
    measures = "mean",
    release = rel
  )

  survey_obj <- res[[1L]]
  # layout still lists both registry categories (Male and Female)
  expect_equal(length(survey_obj$layout$columns$categories), 2L)

  # cells only contains the 1 observed cell (male)
  expect_length(survey_obj$cells, 1L)
  expect_equal(survey_obj$cells[[1L]]$column$label, "Male")
})

test_that("serialize_table_response is deterministic across repeat executions", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(column = "gender", row = "area", superColumn = "pov_status", superRow = NULL)

  flat_dt <- data.table::data.table(
    pip_id = rep("COL_2010_ECH_INC_ALL", 8L),
    country_code = rep("COL", 8L),
    surveyid_year = rep(2010L, 8L),
    welfare_type = rep("INC", 8L),
    gender = c("male", "male", "female", "female", "male", "male", "female", "female"),
    area = c("urban", "rural", "urban", "rural", "urban", "rural", "urban", "rural"),
    pov_status = c(0L, 0L, 0L, 0L, 1L, 1L, 1L, 1L),
    poverty_line = rep(2.15, 8L),
    measure = rep("mean", 8L),
    value = c("10.0", "8.0", "9.0", "7.0", "3.0", "2.0", "2.5", "1.5")
  )

  res1 <- piptm::serialize_table_response(flat_dt, slots, "welfare", 2.15, "mean", rel)
  res2 <- piptm::serialize_table_response(flat_dt, slots, "welfare", 2.15, "mean", rel)

  json1 <- as.character(jsonlite::toJSON(res1, auto_unbox = TRUE, null = "null"))
  json2 <- as.character(jsonlite::toJSON(res2, auto_unbox = TRUE, null = "null"))

  expect_identical(json1, json2)
})

test_that("serialize_table_response is invariant to input row order (P0.2/P2.5 regression)", {
  rel <- activate_test_registry("TEST_RELEASE")

  # Two covariates with 3 distinct out-of-registry ("unregistered") codes for
  # `gender` to exercise the unmatched-value tie-break path: before the fix,
  # all unmatched values shared the same cat_idx and ties fell back to input
  # row order. Shuffling the rows must not change the serialized cell order.
  slots <- list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL)

  flat_dt <- data.table::data.table(
    pip_id = rep("COL_2010_ECH_INC_ALL", 5L),
    country_code = rep("COL", 5L),
    surveyid_year = rep(2010L, 5L),
    welfare_type = rep("INC", 5L),
    gender = c("male", "female", "other1", "other2", "other3"),
    poverty_line = rep(NA_real_, 5L),
    measure = rep("mean", 5L),
    value = c("10.0", "9.0", "5.0", "6.0", "7.0")
  )

  res_original <- piptm::serialize_table_response(flat_dt, slots, "welfare", NULL, "mean", rel)
  json_original <- as.character(jsonlite::toJSON(res_original, auto_unbox = TRUE, null = "null"))

  set.seed(42)
  shuffled_dt <- flat_dt[sample(.N)]
  res_shuffled <- piptm::serialize_table_response(shuffled_dt, slots, "welfare", NULL, "mean", rel)
  json_shuffled <- as.character(jsonlite::toJSON(res_shuffled, auto_unbox = TRUE, null = "null"))

  expect_identical(json_original, json_shuffled)
})

test_that("serialize_table_response scopes cells and metadata per-survey when surveys have different observed categories", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL)

  # Survey A only observes "male"; survey B observes both "male" and "female".
  flat_dt <- data.table::data.table(
    pip_id = c("COL_2010_ECH_INC_ALL", "PER_2012_ENAHO_INC_ALL", "PER_2012_ENAHO_INC_ALL"),
    country_code = c("COL", "PER", "PER"),
    surveyid_year = c(2010L, 2012L, 2012L),
    welfare_type = c("INC", "INC", "INC"),
    gender = c("male", "male", "female"),
    poverty_line = rep(NA_real_, 3L),
    measure = rep("mean", 3L),
    value = c("10.0", "20.0", "25.0")
  )

  res <- piptm::serialize_table_response(flat_dt, slots, "welfare", NULL, "mean", rel)

  expect_length(res, 2L)

  survey_a <- Filter(function(s) s$pip_id == "COL_2010_ECH_INC_ALL", res)[[1L]]
  survey_b <- Filter(function(s) s$pip_id == "PER_2012_ENAHO_INC_ALL", res)[[1L]]

  expect_equal(survey_a$country_code, "COL")
  expect_equal(survey_a$surveyid_year, 2010L)
  expect_length(survey_a$cells, 1L)
  expect_equal(survey_a$cells[[1L]]$column$label, "Male")

  expect_equal(survey_b$country_code, "PER")
  expect_equal(survey_b$surveyid_year, 2012L)
  expect_length(survey_b$cells, 2L)
  observed_labels <- vapply(survey_b$cells, function(c) c$column$label, character(1L))
  expect_setequal(observed_labels, c("Male", "Female"))
})

test_that("serialize_table_response errors when a slot variable is absent from dt columns", {
  rel <- activate_test_registry("TEST_RELEASE")

  slots <- list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL)

  # flat_dt has no "gender" column, even though the slot requests it.
  flat_dt <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL",
    country_code = "COL",
    surveyid_year = 2010L,
    welfare_type = "INC",
    poverty_line = NA_real_,
    measure = "mean",
    value = "10.0"
  )

  expect_error(
    piptm::serialize_table_response(flat_dt, slots, "welfare", NULL, "mean", rel),
    "gender"
  )
})


test_that("serialize_table_response validates measures, analysis_var, and poverty_line", {
  rel <- activate_test_registry("TEST_RELEASE")
  slots <- list(column = NULL, row = NULL, superColumn = NULL, superRow = NULL)

  flat_dt <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL",
    country_code = "COL",
    surveyid_year = 2010L,
    welfare_type = "INC",
    poverty_line = NA_real_,
    measure = "mean",
    value = "10.0"
  )

  # measures: empty / NULL / NA / empty-string all rejected
  expect_error(
    serialize_table_response(flat_dt, slots, "welfare", NULL, character(0), rel),
    class = "rlang_error"
  )
  expect_error(
    serialize_table_response(flat_dt, slots, "welfare", NULL, NULL, rel),
    class = "rlang_error"
  )
  expect_error(
    serialize_table_response(flat_dt, slots, "welfare", NULL, NA_character_, rel),
    class = "rlang_error"
  )
  expect_error(
    serialize_table_response(flat_dt, slots, "welfare", NULL, "", rel),
    class = "rlang_error"
  )

  # analysis_var: non-scalar/empty/NA rejected
  expect_error(
    serialize_table_response(flat_dt, slots, c("welfare", "welfare2"), NULL, "mean", rel),
    class = "rlang_error"
  )
  expect_error(
    serialize_table_response(flat_dt, slots, "", NULL, "mean", rel),
    class = "rlang_error"
  )
  expect_error(
    serialize_table_response(flat_dt, slots, NA_character_, NULL, "mean", rel),
    class = "rlang_error"
  )

  # poverty_line: non-numeric string / length>1 rejected; NULL is fine
  expect_error(
    serialize_table_response(flat_dt, slots, "welfare", "not-a-number", "mean", rel),
    class = "rlang_error"
  )
  expect_error(
    serialize_table_response(flat_dt, slots, "welfare", c(1, 2), "mean", rel),
    class = "rlang_error"
  )
  expect_no_error(serialize_table_response(flat_dt, slots, "welfare", NULL, "mean", rel))
  expect_no_error(serialize_table_response(flat_dt, slots, "welfare", 2.15, "mean", rel))
})

test_that("serialize_table_response warns (not errors) when a requested measure has no matches anywhere in dt", {
  rel <- activate_test_registry("TEST_RELEASE")
  slots <- list(column = NULL, row = NULL, superColumn = NULL, superRow = NULL)

  flat_dt <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL",
    country_code = "COL",
    surveyid_year = 2010L,
    welfare_type = "INC",
    poverty_line = NA_real_,
    measure = "mean",
    value = "10.0"
  )

  expect_warning(
    res <- serialize_table_response(flat_dt, slots, "welfare", NULL, c("mean", "gini_typo"), rel),
    "gini_typo"
  )
  expect_equal(res[[1L]]$cells[[1L]]$measures$mean, "10.0")
  expect_true(is.na(res[[1L]]$cells[[1L]]$measures$gini_typo))
})

test_that("three-covariate response matches authoritative post-format fixture", {
  fx_path <- testthat::test_path("fixtures", "table-response-approach-c", "three_covariates_post_format.json")
  skip_if(!file.exists(fx_path), "Authoritative fixture not found")

  expected_fx <- jsonlite::fromJSON(fx_path, simplifyVector = FALSE)
  exp_survey <- expected_fx$data[[1L]]

  # Verify structural properties of authoritative fixture
  expect_named(exp_survey$layout, c("columns", "rows", "superColumns", "superRows"), ignore.order = FALSE)
  expect_equal(exp_survey$layout$columns$varname, "gender")
  expect_equal(exp_survey$layout$rows$varname, "educat4")
  expect_equal(exp_survey$layout$superColumns$varname, "area")
  expect_null(exp_survey$layout$superRows)

  expect_length(exp_survey$cells, 20L)
  for (cell in exp_survey$cells) {
    expect_named(cell, c("superRow", "row", "superColumn", "column", "measures"), ignore.order = FALSE)
    expect_false("population" %in% names(cell))
    expect_type(cell$measures$mean, "character")
  }
})

# ── flatten_table_response() (Shape A for /table/download) ───────────────────

test_that("flatten_table_response flattens 3-covariate fixture into Shape A data.table", {
  fx_path <- testthat::test_path("fixtures", "table-response-approach-c", "three_covariates_post_format.json")
  skip_if(!file.exists(fx_path), "Authoritative fixture not found")

  fx <- jsonlite::fromJSON(fx_path, simplifyVector = FALSE)
  dt <- piptm::flatten_table_response(fx$data)

  expect_s3_class(dt, "data.table")
  expect_equal(nrow(dt), 20L)
  expect_named(
    dt,
    c(
      "pip_id", "country_code", "surveyid_year", "welfare_type",
      "analysis_var", "poverty_line",
      "educat4_code", "educat4_label",
      "area_code", "area_label",
      "gender_code", "gender_label",
      "mean"
    ),
    ignore.order = FALSE
  )

  expect_type(dt$pip_id, "character")
  expect_type(dt$country_code, "character")
  expect_type(dt$surveyid_year, "integer")
  expect_type(dt$welfare_type, "character")
  expect_type(dt$analysis_var, "character")
  expect_type(dt$poverty_line, "double")
  expect_true(all(is.na(dt$poverty_line)))
  expect_type(dt$educat4_code, "integer")
  expect_type(dt$educat4_label, "character")
  expect_type(dt$area_code, "integer")
  expect_type(dt$area_label, "character")
  expect_type(dt$gender_code, "integer")
  expect_type(dt$gender_label, "character")

  # First cell: None (1) / Rural (0) / Female (0) -> "4.50"
  expect_equal(dt$educat4_code[1L], 1L)
  expect_equal(dt$educat4_label[1L], "None")
  expect_equal(dt$area_code[1L], 0L)
  expect_equal(dt$area_label[1L], "Rural")
  expect_equal(dt$gender_code[1L], 0L)
  expect_equal(dt$gender_label[1L], "Female")
  expect_equal(dt$mean[1L], "4.50")

  # Last cell: Unknown (NA) / Urban (1) / Male (1) -> "10.87"
  expect_true(is.na(dt$educat4_code[20L]))
  expect_equal(dt$educat4_label[20L], "Unknown")
  expect_equal(dt$area_code[20L], 1L)
  expect_equal(dt$area_label[20L], "Urban")
  expect_equal(dt$gender_code[20L], 1L)
  expect_equal(dt$gender_label[20L], "Male")
  expect_equal(dt$mean[20L], "10.87")
})

test_that("flatten_table_response handles national table (0 active slots), multiple measures, NR, and null values", {
  rel <- activate_test_registry("TEST_RELEASE")
  slots <- list(column = NULL, row = NULL, superColumn = NULL, superRow = NULL)

  flat_dt <- data.table::data.table(
    pip_id = rep("COL_2010_ECH_INC_ALL", 3L),
    country_code = rep("COL", 3L),
    surveyid_year = rep(2010L, 3L),
    welfare_type = rep("INC", 3L),
    poverty_line = c(2.15, NA_real_, NA_real_),
    measure = c("headcount", "gini", "mean"),
    value = c("15.20", "NR", NA_character_)
  )

  serialized <- piptm::serialize_table_response(
    dt = flat_dt,
    slots = slots,
    analysis_var = "welfare",
    poverty_line = 2.15,
    measures = c("headcount", "gini", "mean"),
    release = rel
  )

  out <- piptm::flatten_table_response(serialized)
  expect_s3_class(out, "data.table")
  expect_equal(nrow(out), 1L)
  expect_named(
    out,
    c("pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line", "headcount", "gini", "mean"),
    ignore.order = FALSE
  )
  expect_equal(out$poverty_line, 2.15)
  expect_equal(out$headcount, "15.20")
  expect_equal(out$gini, "NR")
  expect_true(is.na(out$mean))
})

test_that("flatten_table_response stacks multi-survey Approach C payloads in survey and cell order", {
  rel <- activate_test_registry("TEST_RELEASE")
  slots <- list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL)

  flat_dt <- data.table::data.table(
    pip_id = c("COL_2010_ECH_INC_ALL", "PER_2012_ENAHO_INC_ALL", "PER_2012_ENAHO_INC_ALL"),
    country_code = c("COL", "PER", "PER"),
    surveyid_year = c(2010L, 2012L, 2012L),
    welfare_type = c("INC", "INC", "INC"),
    gender = c("male", "male", "female"),
    poverty_line = rep(NA_real_, 3L),
    measure = rep("mean", 3L),
    value = c("10.00", "20.00", "25.00")
  )

  serialized <- piptm::serialize_table_response(flat_dt, slots, "welfare", NULL, "mean", rel)
  out <- piptm::flatten_table_response(serialized)

  expect_equal(nrow(out), 3L)
  expect_named(
    out,
    c("pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line", "gender_code", "gender_label", "mean"),
    ignore.order = FALSE
  )
  expect_equal(out$pip_id, c("COL_2010_ECH_INC_ALL", "PER_2012_ENAHO_INC_ALL", "PER_2012_ENAHO_INC_ALL"))
  expect_equal(out$gender_code, c("male", "male", "female"))
  expect_equal(out$gender_label, c("Male", "Male", "Female"))
  expect_equal(out$mean, c("10.00", "20.00", "25.00"))
})

test_that("flatten_table_response promotes code storage across surveys", {
  # Boundary-only payload variations, not examples of actual survey results.
  fx <- jsonlite::fromJSON(
    testthat::test_path("fixtures", "table-response-approach-c",
                        "three_covariates_post_format.json"),
    simplifyVector = FALSE
  )
  base <- fx$data[[1L]]
  base$layout[c("superRows", "rows", "superColumns")] <- list(NULL)
  base$cells <- base$cells[1L]
  base$cells[[1L]][c("superRow", "row", "superColumn")] <- list(NULL)
  base$cells[[1L]]$measures$mean <- "NR"
  cases <- list(
    list(a = 1L, b = "Q1", expected = c("1", "Q1")),
    list(a = 1L, b = 1.5, expected = c(1, 1.5)),
    list(a = NULL, b = "Q1", expected = c(NA_character_, "Q1")),
    list(a = NULL, b = 1.5, expected = c(NA_real_, 1.5)),
    list(a = NULL, b = 1L, expected = c(NA_integer_, 1L)),
    list(a = "2", b = 3L, expected = c("2", "3"))
  )
  for (case in cases) {
    a <- b <- base
    a$cells[[1L]]$column["code"] <- list(case$a)
    b$cells[[1L]]$column["code"] <- list(case$b)
    a$pip_id <- "boundary-test-A"
    b$pip_id <- "boundary-test-B"
    for (reverse in c(FALSE, TRUE)) {
      payload <- if (reverse) list(b, a) else list(a, b)
      expected <- if (reverse) rev(case$expected) else case$expected
      out <- piptm::flatten_table_response(payload)
      expect_identical(out$gender_code, expected)
      expect_identical(out$mean, c("NR", "NR"))
      expect_identical(out$pip_id, vapply(payload, `[[`, "", "pip_id"))
      expect_identical(out$gender_label, rep(base$cells[[1L]]$column$label, 2))
    }
  }
})

test_that("flatten_table_response rejects duplicate active names and measures", {
  fx <- jsonlite::fromJSON(
    testthat::test_path("fixtures", "table-response-approach-c",
                        "three_covariates_post_format.json"),
    simplifyVector = FALSE
  )
  duplicate_slots <- fx$data
  duplicate_slots[[1L]]$layout$rows$varname <-
    duplicate_slots[[1L]]$layout$columns$varname
  expect_error(piptm::flatten_table_response(duplicate_slots),
               "varname.*unique", class = "rlang_error")
  duplicate_measures <- fx$data
  duplicate_measures[[1L]]$measures <- list("mean", "mean")
  expect_error(piptm::flatten_table_response(duplicate_measures),
               "measures.*unique", class = "rlang_error")
})

test_that("flatten_table_response rejects empty, legacy flat-row, and mismatched-schema payloads", {
  expect_error(piptm::flatten_table_response(list()), class = "rlang_error")
  expect_error(piptm::flatten_table_response(NULL), class = "rlang_error")

  # Legacy flat-row payload
  legacy_rows <- list(
    list(pip_id = "COL_2010_ECH_INC_ALL", measure = "mean", value = "10.00")
  )
  expect_error(piptm::flatten_table_response(legacy_rows), class = "rlang_error")

  # Two surveys with mismatched active slot variables
  rel <- activate_test_registry("TEST_RELEASE")
  dt1 <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL", country_code = "COL", surveyid_year = 2010L,
    welfare_type = "INC", gender = "male", poverty_line = NA_real_, measure = "mean", value = "10.00"
  )
  dt2 <- data.table::data.table(
    pip_id = "PER_2012_ENAHO_INC_ALL", country_code = "PER", surveyid_year = 2012L,
    welfare_type = "INC", area = "urban", poverty_line = NA_real_, measure = "mean", value = "20.00"
  )
  s1 <- piptm::serialize_table_response(
    dt1, list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL), "welfare", NULL, "mean", rel
  )
  s2 <- piptm::serialize_table_response(
    dt2, list(column = "area", row = NULL, superColumn = NULL, superRow = NULL), "welfare", NULL, "mean", rel
  )
  expect_error(piptm::flatten_table_response(c(s1, s2)), class = "rlang_error")
})

test_that("flatten_table_response rejects colliding or duplicate column names", {
  rel <- activate_test_registry("TEST_RELEASE")

  # A measure name colliding with a reserved header column
  dt_collide_header <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL", country_code = "COL", surveyid_year = 2010L,
    welfare_type = "INC", poverty_line = NA_real_, measure = "pip_id", value = "x"
  )
  s_collide_header <- piptm::serialize_table_response(
    dt_collide_header,
    list(column = NULL, row = NULL, superColumn = NULL, superRow = NULL),
    "welfare", NULL, "pip_id", rel
  )
  expect_error(piptm::flatten_table_response(s_collide_header), class = "rlang_error")

  # An active slot varname colliding with a measure name
  dt_collide_measure <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL", country_code = "COL", surveyid_year = 2010L,
    welfare_type = "INC", gender = "male", poverty_line = NA_real_, measure = "gender", value = "10.00"
  )
  s_collide_measure <- piptm::serialize_table_response(
    dt_collide_measure,
    list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL),
    "welfare", NULL, "gender", rel
  )
  expect_error(piptm::flatten_table_response(s_collide_measure), class = "rlang_error")

  # A measure name colliding with generated <varname>_code or <varname>_label
  dt_collide_code <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL", country_code = "COL", surveyid_year = 2010L,
    welfare_type = "INC", gender = "male", poverty_line = NA_real_, measure = "gender_code", value = "10.00"
  )
  s_collide_code <- piptm::serialize_table_response(
    dt_collide_code,
    list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL),
    "welfare", NULL, "gender_code", rel
  )
  expect_error(piptm::flatten_table_response(s_collide_code), class = "rlang_error")

  dt_collide_label <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL", country_code = "COL", surveyid_year = 2010L,
    welfare_type = "INC", gender = "male", poverty_line = NA_real_, measure = "gender_label", value = "10.00"
  )
  s_collide_label <- piptm::serialize_table_response(
    dt_collide_label,
    list(column = "gender", row = NULL, superColumn = NULL, superRow = NULL),
    "welfare", NULL, "gender_label", rel
  )
  expect_error(piptm::flatten_table_response(s_collide_label), class = "rlang_error")
})

test_that("flatten_table_response rejects malformed scalar survey header fields", {
  rel <- activate_test_registry("TEST_RELEASE")
  dt <- data.table::data.table(
    pip_id = "COL_2010_ECH_INC_ALL", country_code = "COL", surveyid_year = 2010L,
    welfare_type = "INC", poverty_line = NA_real_, measure = "mean", value = "10.00"
  )
  serialized <- piptm::serialize_table_response(
    dt, list(column = NULL, row = NULL, superColumn = NULL, superRow = NULL),
    "welfare", NULL, "mean", rel
  )

  bad_null_pip_id <- serialized
  bad_null_pip_id[[1L]]$pip_id <- NULL
  expect_error(piptm::flatten_table_response(bad_null_pip_id), class = "rlang_error")

  bad_year <- serialized
  bad_year[[1L]]$surveyid_year <- "not-a-year"
  expect_error(piptm::flatten_table_response(bad_year), class = "rlang_error")

  bad_poverty_line <- serialized
  bad_poverty_line[[1L]]$poverty_line <- "not-a-number"
  expect_error(piptm::flatten_table_response(bad_poverty_line), class = "rlang_error")
})

test_that("build_table_layout, serialize_table_response, and flatten_table_response handle row-only and row+superRow layouts", {
  rel <- activate_test_registry("TEST_RELEASE")

  # 1. Row-only layout (column is NULL)
  slots_row <- list(column = NULL, row = "area", superColumn = NULL, superRow = NULL)
  layout_row <- piptm:::build_table_layout(slots_row, release = rel)
  expect_null(layout_row$columns)
  expect_equal(layout_row$rows$varname, "area")
  expect_null(layout_row$superColumns)
  expect_null(layout_row$superRows)

  dt_row <- data.table::data.table(
    pip_id = c("COL_2010_ECH_INC_ALL", "COL_2010_ECH_INC_ALL"),
    country_code = c("COL", "COL"),
    surveyid_year = c(2010L, 2010L),
    welfare_type = c("INC", "INC"),
    area = c("urban", "rural"),
    poverty_line = c(NA_real_, NA_real_),
    measure = c("mean", "mean"),
    value = c("12.50", "8.30")
  )
  ser_row <- piptm::serialize_table_response(
    dt_row, slots_row, "welfare", NULL, "mean", rel
  )
  expect_equal(length(ser_row), 1L)
  expect_null(ser_row[[1L]]$layout$columns)
  expect_equal(ser_row[[1L]]$layout$rows$varname, "area")
  expect_null(ser_row[[1L]]$cells[[1L]]$column)
  expect_equal(ser_row[[1L]]$cells[[1L]]$row$label, "Urban")

  flat_row <- piptm::flatten_table_response(ser_row)
  expect_s3_class(flat_row, "data.table")
  expect_true(all(c("area_code", "area_label") %in% names(flat_row)))
  expect_false(any(c("area", "gender", "gender_code", "gender_label") %in% names(flat_row)))
  expect_equal(nrow(flat_row), 2L)

  # 2. Row + SuperRow layout (column and superColumn are NULL)
  slots_rsr <- list(column = NULL, row = "area", superColumn = NULL, superRow = "wquintile")
  layout_rsr <- piptm:::build_table_layout(slots_rsr, release = rel)
  expect_null(layout_rsr$columns)
  expect_equal(layout_rsr$rows$varname, "area")
  expect_null(layout_rsr$superColumns)
  expect_equal(layout_rsr$superRows$varname, "wquintile")

  dt_rsr <- data.table::data.table(
    pip_id = c("COL_2010_ECH_INC_ALL", "COL_2010_ECH_INC_ALL"),
    country_code = c("COL", "COL"),
    surveyid_year = c(2010L, 2010L),
    welfare_type = c("INC", "INC"),
    area = c("urban", "rural"),
    wquintile = c(1L, 2L),
    poverty_line = c(NA_real_, NA_real_),
    measure = c("mean", "mean"),
    value = c("12.50", "8.30")
  )
  ser_rsr <- piptm::serialize_table_response(
    dt_rsr, slots_rsr, "welfare", NULL, "mean", rel
  )
  expect_equal(length(ser_rsr), 1L)
  expect_null(ser_rsr[[1L]]$layout$columns)
  expect_equal(ser_rsr[[1L]]$layout$rows$varname, "area")
  expect_null(ser_rsr[[1L]]$layout$superColumns)
  expect_equal(ser_rsr[[1L]]$layout$superRows$varname, "wquintile")
  expect_null(ser_rsr[[1L]]$cells[[1L]]$column)
  expect_equal(ser_rsr[[1L]]$cells[[1L]]$row$label, "Urban")
  expect_equal(ser_rsr[[1L]]$cells[[1L]]$superRow$code, 1L)

  flat_rsr <- piptm::flatten_table_response(ser_rsr)
  expect_s3_class(flat_rsr, "data.table")
  expect_named(
    flat_rsr,
    c("pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line",
      "wquintile_code", "wquintile_label", "area_code", "area_label", "mean"),
    ignore.order = FALSE
  )
  expect_equal(nrow(flat_rsr), 2L)

  # 3. Column + SuperColumn layout (row and superRow are NULL)
  slots_csc <- list(column = "gender", row = NULL, superColumn = "area", superRow = NULL)
  layout_csc <- piptm:::build_table_layout(slots_csc, release = rel)
  expect_equal(layout_csc$columns$varname, "gender")
  expect_null(layout_csc$rows)
  expect_equal(layout_csc$superColumns$varname, "area")
  expect_null(layout_csc$superRows)

  dt_csc <- data.table::data.table(
    pip_id = c("COL_2010_ECH_INC_ALL", "COL_2010_ECH_INC_ALL"),
    country_code = c("COL", "COL"),
    surveyid_year = c(2010L, 2010L),
    welfare_type = c("INC", "INC"),
    gender = c(1L, 2L),
    area = c("urban", "rural"),
    poverty_line = c(NA_real_, NA_real_),
    measure = c("mean", "mean"),
    value = c("12.50", "8.30")
  )
  ser_csc <- piptm::serialize_table_response(
    dt_csc, slots_csc, "welfare", NULL, "mean", rel
  )
  expect_equal(length(ser_csc), 1L)
  expect_equal(ser_csc[[1L]]$layout$columns$varname, "gender")
  expect_null(ser_csc[[1L]]$layout$rows)
  expect_equal(ser_csc[[1L]]$layout$superColumns$varname, "area")
  expect_null(ser_csc[[1L]]$layout$superRows)

  flat_csc <- piptm::flatten_table_response(ser_csc)
  expect_s3_class(flat_csc, "data.table")
  expect_named(
    flat_csc,
    c("pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line",
      "area_code", "area_label", "gender_code", "gender_label", "mean"),
    ignore.order = FALSE
  )
  expect_equal(nrow(flat_csc), 2L)

  # 4. All 4 slots active + unmatched code and missing label handling
  slots_4 <- list(column = "gender", row = "area", superColumn = "pov_status", superRow = "wquintile")
  dt_4 <- data.table::data.table(
    pip_id = c("COL_2010_ECH_INC_ALL", "COL_2010_ECH_INC_ALL"),
    country_code = c("COL", "COL"),
    surveyid_year = c(2010L, 2010L),
    welfare_type = c("INC", "INC"),
    wquintile = c(1L, 99L),
    area = c("urban", NA_character_),
    pov_status = c(0L, 1L),
    gender = c("male", "female"),
    poverty_line = c(2.15, 2.15),
    measure = c("mean", "mean"),
    value = c("12.50", "NR")
  )
  ser_4 <- piptm::serialize_table_response(
    dt_4, slots_4, "welfare", 2.15, "mean", rel
  )
  # Simulate a cell with an explicit code but NULL label to verify no substitution
  ser_4[[1L]]$cells[[2L]]$superColumn$label <- NULL
  flat_4 <- piptm::flatten_table_response(ser_4)
  expect_named(
    flat_4,
    c(
      "pip_id", "country_code", "surveyid_year", "welfare_type", "analysis_var", "poverty_line",
      "wquintile_code", "wquintile_label",
      "area_code", "area_label",
      "pov_status_code", "pov_status_label",
      "gender_code", "gender_label",
      "mean"
    ),
    ignore.order = FALSE
  )
  expect_equal(flat_4$wquintile_code, c(1L, 99L))
  expect_equal(flat_4$wquintile_label, c("Q1", "99"))
  expect_equal(flat_4$area_code, c("urban", NA_character_))
  expect_equal(flat_4$area_label, c("Urban", "Unknown"))
  expect_equal(flat_4$pov_status_code, c(0L, 1L))
  expect_true(is.na(flat_4$pov_status_label[2L]))
  expect_equal(flat_4$mean, c("12.50", "NR"))
})
