# These are boundary-test payload mutations, not real survey observations.
.integrity_survey <- function(codes) {
  fx <- jsonlite::fromJSON(
    testthat::test_path("fixtures", "table-response-approach-c",
                        "three_covariates_post_format.json"),
    simplifyVector = FALSE
  )
  s <- fx$data[[1L]]
  s$layout[c("superRows", "rows", "superColumns")] <- list(NULL)
  cell <- s$cells[[1L]]
  cell[c("superRow", "row", "superColumn")] <- list(NULL)
  cell$measures$mean <- "NR"
  s$cells <- lapply(codes, function(code) {
    x <- cell
    x$column["code"] <- list(code)
    x
  })
  s
}

test_that("download character promotion round-trips distinct double codes", {
  codes <- c(1.234567890123456, 1.234567890123457)
  s <- .integrity_survey(c(as.list(codes), list("Q1")))
  out <- piptm::flatten_table_response(list(s))
  expect_identical(as.numeric(out$gender_code[1:2]), codes)
  expect_equal(length(unique(out$gender_code)), 3L)
  a <- .integrity_survey(as.list(codes))
  b <- .integrity_survey(list("Q1"))
  for (payload in list(list(a, b), list(b, a))) {
    out <- piptm::flatten_table_response(payload)
    expect_identical(as.numeric(out$gender_code[out$gender_code != "Q1"]), codes)
    expect_equal(length(unique(out$gender_code)), 3L)
    expect_true(all(out$mean == "NR"))
  }
})

test_that("download preserves literal character identifiers and true missingness", {
  codes <- list("001", "1", "NA", "null", " 1 ", NULL, NA_character_)
  out <- piptm::flatten_table_response(list(.integrity_survey(codes)))
  expect_identical(out$gender_code,
                   c("001", "1", "NA", "null", " 1 ", NA, NA))
})

test_that("download validates original category field structure and exact keys", {
  for (bad in list(list(unexpected = 1), list(1, NULL), list(list(1)),
                   c(1, 2), TRUE, Inf)) {
    s <- .integrity_survey(list(1L))
    s$cells[[1L]]$column["code"] <- list(bad)
    expect_error(piptm::flatten_table_response(list(s)), "code",
                 class = "rlang_error")
  }
  for (bad in list(list(unexpected = "A"), list("A", NULL), list(list("A")))) {
    s <- .integrity_survey(list(1L))
    s$cells[[1L]]$column["label"] <- list(bad)
    expect_error(piptm::flatten_table_response(list(s)), "label",
                 class = "rlang_error")
  }
  s <- .integrity_survey(list(1L))
  s$cells[[1L]]$column <- list(codeExtra = 1, labelExtra = "A")
  expect_error(piptm::flatten_table_response(list(s)), "code.*label",
               class = "rlang_error")
  s$cells[[1L]]$column <- list(code = list("001"), label = list("A"))
  out <- piptm::flatten_table_response(list(s))
  expect_identical(out$gender_code, "001")
  expect_identical(out$gender_label, "A")
  s$cells[[1L]]$column <- list(
    code = structure(list(), names = character()), label = "Unknown"
  )
  out <- piptm::flatten_table_response(list(s))
  expect_true(is.na(out$gender_code))
  expect_identical(out$gender_label, "Unknown")
})

test_that("download rejects overlaps between active and generated names", {
  s <- .integrity_survey(list(1L))
  s$layout$rows <- list(varname = "gender_code")
  s$cells[[1L]]$row <- list(code = 1L, label = "A")
  expect_error(piptm::flatten_table_response(list(s)), "collide",
               class = "rlang_error")
})
