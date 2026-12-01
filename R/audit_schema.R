# Parquet schema audit
#
# Detects survey files whose column types deviate from the canonical Arrow
# schema (see pip_arrow_schema()). A survey stored with a different type than
# its peers (e.g. a legacy dictionary<string> `gender` among int32 files) makes
# any multi-survey request that includes it fail inside Arrow. Run this after
# each ingestion to list the files that need regenerating in {pipdata}.

#' Expected Arrow type string for a Parquet column
#'
#' Required columns take their type from [pip_arrow_schema()]; `welfare_*`
#' columns and the continuous dimensions (`.PIPTM_CONTINUOUS_DIMS`) are
#' `double`; every other column is an optional dimension and defaults to
#' `int32`, mirroring [pip_arrow_schema()].
#'
#' @param column Character scalar column name.
#' @param required_types Named character vector of required-column type
#'   strings (precomputed once per audit).
#'
#' @return Character scalar Arrow type string (e.g. `"int32"`, `"double"`,
#'   `"string"`).
#' @keywords internal
#' @noRd
.expected_arrow_type <- function(column, required_types) {
  if (column %in% names(required_types)) {
    return(unname(required_types[[column]]))
  }
  if (startsWith(column, "welfare_") || column %in% .PIPTM_CONTINUOUS_DIMS) {
    return("double")
  }
  "int32"
}

#' Audit survey Parquet files against the canonical Arrow schema
#'
#' Reads the Parquet footer (metadata only, no data) of every survey in a
#' release manifest and reports each column whose Arrow type differs from the
#' canonical schema. Surveys listed in the result must be regenerated upstream
#' in \{pipdata\} before they can be safely combined with other surveys in a
#' table request.
#'
#' Expected types follow [pip_arrow_schema()]: required columns use their
#' declared type, `welfare_*` columns and the continuous dimensions `age` and
#' `hsize` are `double`, and every other column is an `int32` dimension.
#'
#' @param release Character scalar release ID (e.g. `"20260401_TEST"`).
#'   Defaults to [piptm_current_release()].
#' @param progress Logical; show a progress bar. Defaults to
#'   `interactive()`.
#'
#' @return A [data.table::data.table()] with one row per problem and columns
#'   `pip_id`, `country_code`, `year`, `welfare_type`, `version`, `column`,
#'   `found`, `expected`, and `issue`. `issue` is `"type_mismatch"` (the
#'   column's Arrow type is `found` but `expected` was required) or
#'   `"unreadable"` (the survey's file could not be located or read; `column`
#'   is `NA` and `found` holds the reason). Zero rows when every survey
#'   conforms.
#'
#' @seealso [pip_arrow_schema()], [load_surveys()]
#' @family schema
#' @export
#' @examples
#' \dontrun{
#' set_manifest_dir("//server/manifests")
#' set_arrow_root("//server/pip/arrow")
#' problems <- piptm_audit_arrow_schema("20260401_TEST")
#' unique(problems$pip_id)
#' }
piptm_audit_arrow_schema <- function(release = NULL, progress = interactive()) {
  mf <- piptm_manifest(release)

  arrow_root <- piptm_arrow_root()
  if (is.null(arrow_root)) {
    piptm_abort(
      c(
        "Arrow root is not configured.",
        "i" = "Call {.fn set_arrow_root} to set the path to the Arrow repository."
      ),
      user_message = "Survey data is temporarily unavailable because the data repository is not configured."
    )
  }

  fields <- pip_arrow_schema()$fields
  required_types <- vapply(fields, function(f) f$type$ToString(), character(1L))

  empty <- data.table::data.table(
    pip_id = character(0L), country_code = character(0L),
    year = integer(0L), welfare_type = character(0L),
    version = character(0L), column = character(0L),
    found = character(0L), expected = character(0L),
    issue = character(0L)
  )

  n <- nrow(mf)
  if (n == 0L) {
    return(empty)
  }

  if (progress) {
    cli::cli_progress_bar("Auditing Parquet schemas", total = n)
  }

  rows <- vector("list", n)
  for (i in seq_len(n)) {
    e <- mf[i]
    base <- list(
      pip_id = e$pip_id, country_code = e$country_code, year = e$year,
      welfare_type = e$welfare_type, version = e$version
    )

    rows[[i]] <- tryCatch(
      {
        file <- .build_parquet_paths(
          arrow_root, e$country_code, e$year, e$welfare_type, e$version
        )
        schema <- arrow::ParquetFileReader$create(file)$GetSchema()
        cols   <- schema$names
        found  <- vapply(
          cols, function(cn) schema$GetFieldByName(cn)$type$ToString(),
          character(1L), USE.NAMES = FALSE
        )
        expected <- vapply(
          cols, .expected_arrow_type, character(1L),
          required_types = required_types, USE.NAMES = FALSE
        )
        bad <- found != expected
        if (any(bad)) {
          data.table::as.data.table(c(
            base,
            list(column = cols[bad], found = found[bad],
                 expected = expected[bad], issue = "type_mismatch")
          ))
        } else {
          NULL
        }
      },
      error = function(err) {
        data.table::as.data.table(c(
          base,
          list(column = NA_character_,
               found = conditionMessage(err), expected = NA_character_,
               issue = "unreadable")
        ))
      }
    )

    if (progress) cli::cli_progress_update()
  }
  if (progress) cli::cli_progress_done()

  out <- data.table::rbindlist(rows, use.names = TRUE)
  if (nrow(out) == 0L) empty else out
}
