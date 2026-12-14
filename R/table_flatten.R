# Table Download Flattener (Approach C -> Shape A)
#
# Stateless, registry-free flattening of Approach C `/table` response objects
# (per-survey `layout` + `cells[]`) into a rectangular Shape A data.table for
# `POST /table/download` CSV/RDS export.
#
# Deliberately kept in its own module, separate from table_response.R, which
# owns the registry-backed outbound /table serialization path
# (build_table_layout(), serialize_table_response(), etc.). This flattener
# must remain strictly registry- and Arrow-free: it only re-shapes a JSON
# payload the client already received from /table.

#' Flatten an Approach C `/table` response into a Shape A data.table
#'
#' Statelessly converts a list of per-survey Approach C objects (as returned by
#' [serialize_table_response()] or parsed from the `/table` JSON response with
#' `simplifyVector = FALSE`) into a rectangular [data.table::data.table()]
#' suitable for CSV or RDS export by `POST /table/download`.
#'
#' Each element of a survey's `cells` array becomes one row in the returned
#' table, with columns ordered as:
#' \enumerate{
#'   \item Six leading survey header columns (always present): `pip_id`
#'     (character), `country_code` (character), `surveyid_year` (integer),
#'     `welfare_type` (character), `analysis_var` (character), and
#'     `poverty_line` (numeric; `NA_real_` when `NULL`).
#'   \item Active dimension columns in visual-hierarchy order
#'     (`superRows` \eqn{\rightarrow} `rows` \eqn{\rightarrow} `superColumns`
#'     \eqn{\rightarrow} `columns`): for each active slot named
#'     `layout[[slot]]$varname` (e.g. `educat4`, `area`, `gender`), two
#'     adjacent columns are emitted — `<varname>_code` (the cell's category
#'     `code`, inferred per survey/slot as integer for whole numeric codes
#'     within the supported integer range, otherwise double for numeric codes,
#'     otherwise character; all-missing slots default to integer).
#'     Across surveys, double promotes integer and character promotes numeric
#'     types, using round-trip-safe text for numeric codes. Character codes
#'     are preserved verbatim, including leading zeros and literal `"NA"` or
#'     `"null"`. Absent codes and actual missing values become missing codes
#'     independently of their labels. Flat singleton wrappers and empty
#'     containers from the producer are accepted; nested fields are rejected.
#'     The second
#'     column is
#'     `<varname>_label` (the cell's category `label` as character;
#'     `NA_character_` when `NULL`). Unused slots (`NULL` in `layout`) are
#'     omitted; a national table (all slots `NULL`) emits zero dimension
#'     columns.
#'   \item One character column per measure in the survey's `measures` order,
#'     preserving formatted display strings verbatim (`"4.50"`, `"NR"`, or
#'     `NA_character_` when `NULL`). Measure values are never coerced to
#'     numeric.
#' }
#'
#' @param data A non-empty list of per-survey Approach C objects (each carrying
#'   header fields, `measures`, `layout`, and `cells`).
#'
#' @return A [data.table::data.table()] with one row per cell across all
#'   surveys in `data`.
#'
#' @section Errors:
#' Aborts via [cli::cli_abort()] if `data` is `NULL`, empty, not a list of
#' Approach C survey objects (for example, legacy flat-row objects lacking
#' `layout` and `cells`), missing required survey/layout/cell fields, if
#' active layout slot `varname` values or `measures` names are duplicated or
#' collide with each other or with the reserved header columns, if survey
#' header scalar fields are missing/malformed, or if multiple surveys in
#' `data` do not share identical active slot variable names and measure names.
#'
#' @family api
#' @export
#' @examples
#' survey <- list(
#'   pip_id = "COL_2010_ECH_INC_ALL",
#'   country_code = "COL",
#'   surveyid_year = 2010L,
#'   welfare_type = "INC",
#'   poverty_line = NULL,
#'   analysis_var = "welfare",
#'   measures = list("mean"),
#'   layout = list(
#'     columns = list(
#'       varname = "gender",
#'       label = "Gender",
#'       categories = list(
#'         list(code = 0L, label = "Female"),
#'         list(code = 1L, label = "Male")
#'       )
#'     ),
#'     rows = NULL,
#'     superColumns = NULL,
#'     superRows = NULL
#'   ),
#'   cells = list(
#'     list(
#'       superRow = NULL,
#'       row = NULL,
#'       superColumn = NULL,
#'       column = list(code = 0L, label = "Female"),
#'       measures = list(mean = "4.50")
#'     ),
#'     list(
#'       superRow = NULL,
#'       row = NULL,
#'       superColumn = NULL,
#'       column = list(code = 1L, label = "Male"),
#'       measures = list(mean = "5.15")
#'     )
#'   )
#' )
#' flatten_table_response(list(survey))
flatten_table_response <- function(data) {
  if (is.null(data) || !is.list(data) || is.data.frame(data) || length(data) == 0L) {
    cli::cli_abort(
      "`data` must be a non-empty array of Approach C survey objects (with `layout` and `cells`)."
    )
  }

  ref_slot_keys <- NULL
  ref_dim_cols  <- NULL
  ref_measures  <- NULL

  survey_tables <- vector("list", length(data))

  for (s_idx in seq_along(data)) {
    spec <- .flatten_single_survey(data[[s_idx]])

    if (s_idx == 1L) {
      ref_slot_keys <- spec$active_cell_slots
      ref_dim_cols  <- spec$active_varnames
      ref_measures  <- spec$measures_vec
    } else {
      if (!identical(spec$active_varnames, ref_dim_cols) ||
          !identical(spec$active_cell_slots, ref_slot_keys)) {
        cli::cli_abort(
          "All surveys in `data` must share identical active layout slot variables."
        )
      }
      if (!identical(spec$measures_vec, ref_measures)) {
        cli::cli_abort(
          "All surveys in `data` must share identical `measures`."
        )
      }
    }

    survey_tables[[s_idx]] <- spec$table
  }

  if (length(survey_tables) > 1L && length(ref_dim_cols) > 0L) {
    code_cols <- paste0(ref_dim_cols, "_code")
    for (cc in code_cols) {
      col_types <- vapply(
        survey_tables,
        function(dt) typeof(dt[[cc]]),
        character(1L)
      )
      if (length(unique(col_types)) > 1L) {
        if ("character" %in% col_types) {
          for (s_i in seq_along(survey_tables)) {
            data.table::set(
              survey_tables[[s_i]],
              j = cc,
              value = .download_code_text(survey_tables[[s_i]][[cc]])
            )
          }
        } else if ("double" %in% col_types) {
          for (s_i in seq_along(survey_tables)) {
            data.table::set(
              survey_tables[[s_i]],
              j = cc,
              value = as.numeric(survey_tables[[s_i]][[cc]])
            )
          }
        }
      }
    }
  }

  data.table::rbindlist(survey_tables, use.names = FALSE, fill = FALSE)
}

#' Validate and flatten a single Approach C survey object into Shape A columns
#'
#' Internal helper for [flatten_table_response()]. Validates one survey
#' object's schema (required keys, `layout` slots, `cells` shape, scalar
#' header fields, and column-name collisions) and builds its per-survey
#' [data.table::data.table()].
#'
#' @param s A single Approach C survey object (one element of `data` passed to
#'   [flatten_table_response()]).
#'
#' @return A list with elements `table` (a `data.table` for this survey),
#'   `active_cell_slots` (character vector of active layout slot keys, in
#'   visual-hierarchy order), `active_varnames` (character vector of the
#'   corresponding `varname` values), and `measures_vec` (character vector of
#'   measure names) — the latter three are used by [flatten_table_response()]
#'   to enforce cross-survey schema consistency.
#' @keywords internal
.flatten_single_survey <- function(s) {
  req_survey_keys <- c(
    "pip_id", "country_code", "surveyid_year",
    "welfare_type", "analysis_var", "measures", "layout", "cells"
  )
  layout_slot_map <- c(
    superRow    = "superRows",
    row         = "rows",
    superColumn = "superColumns",
    column      = "columns"
  )
  req_layout_keys <- unname(layout_slot_map)
  req_cell_keys <- c("superRow", "row", "superColumn", "column", "measures")

  if (!is.list(s) || is.data.frame(s) || !all(req_survey_keys %in% names(s))) {
    cli::cli_abort(
      c(
        "Each element of `data` must be an Approach C survey object containing: {.val {req_survey_keys}}.",
        "i" = "Legacy flat-row payloads are not supported by `/table/download`."
      )
    )
  }

  layout <- s$layout
  if (!is.list(layout) || is.data.frame(layout) || !all(req_layout_keys %in% names(layout))) {
    cli::cli_abort(
      "Survey `layout` must be an object containing keys: {.val {req_layout_keys}}."
    )
  }

  slot_names_vec <- names(layout_slot_map)
  is_active <- logical(length(slot_names_vec))
  varnames_tmp <- character(length(slot_names_vec))
  for (k_idx in seq_along(slot_names_vec)) {
    l_key <- layout_slot_map[[k_idx]]
    slot_obj <- layout[[l_key]]
    if (!is.null(slot_obj) && length(slot_obj) > 0L) {
      if (!is.list(slot_obj) || is.null(slot_obj$varname) ||
          !nzchar(trimws(as.character(slot_obj$varname)[1L]))) {
        cli::cli_abort(
          "Active layout slot {.val {l_key}} must contain a non-empty `varname`."
        )
      }
      is_active[[k_idx]] <- TRUE
      varnames_tmp[[k_idx]] <- trimws(as.character(slot_obj$varname)[1L])
    }
  }
  active_cell_slots <- unname(slot_names_vec[is_active])
  active_varnames   <- unname(varnames_tmp[is_active])

  measures_vec <- unname(as.character(unlist(s$measures, use.names = FALSE)))
  if (length(measures_vec) == 0L || anyNA(measures_vec) || any(!nzchar(measures_vec))) {
    cli::cli_abort("Survey `measures` must be a non-empty array of measure names.")
  }

  cells <- s$cells
  if (!is.list(cells) || is.data.frame(cells) || length(cells) == 0L) {
    cli::cli_abort("Survey `cells` must be a non-empty array of cell objects.")
  }

  n_cells <- length(cells)

  # Validate cells while extracting all dimension codes/labels and measure values.
  # This keeps the payload traversal to one pass instead of validating once
  # and then rescanning it for every output column.
  dim_codes_raw <- vector("list", length(active_cell_slots))
  for (i in seq_along(active_cell_slots)) {
    dim_codes_raw[[i]] <- vector("list", n_cells)
  }
  dim_values <- matrix(
    NA_character_,
    nrow = n_cells,
    ncol = length(active_cell_slots)
  )
  measure_values <- matrix(
    NA_character_,
    nrow = n_cells,
    ncol = length(measures_vec),
    dimnames = list(NULL, measures_vec)
  )
  for (c_idx in seq_len(n_cells)) {
    cell <- cells[[c_idx]]
    if (!is.list(cell) || is.data.frame(cell) || !all(req_cell_keys %in% names(cell)) ||
        !is.list(cell$measures)) {
      cli::cli_abort(
        "Each element of `cells` must be an object containing: {.val {req_cell_keys}}."
      )
    }

    for (i in seq_along(active_cell_slots)) {
      c_slot <- active_cell_slots[[i]]
      slot_val <- cell[[c_slot]]
      if (!is.null(slot_val) && (!is.list(slot_val) || is.data.frame(slot_val))) {
        cli::cli_abort(
          "Cell active slot {.val {c_slot}} must be a `{{code, label}}` object or `null`."
        )
      }
      if (!is.null(slot_val)) {
        if (anyDuplicated(names(slot_val)) ||
            length(setdiff(names(slot_val), c("code", "label"))) > 0L) {
          cli::cli_abort("Cell category fields must use exact `code` and `label` names.")
        }
        raw_code <- slot_val[["code", exact = TRUE]]
        if (is.list(raw_code) && !length(raw_code)) {
          raw_code <- NULL
        }
        if (is.list(raw_code) && is.null(names(raw_code)) &&
            length(raw_code) == 1L && !is.list(raw_code[[1L]])) {
          raw_code <- raw_code[[1L]]
        }
        if (is.list(raw_code) || length(raw_code) > 1L ||
            (!is.null(raw_code) && length(raw_code) > 0L &&
             !(is.character(raw_code) || is.numeric(raw_code) ||
               (is.logical(raw_code) && is.na(raw_code))))) {
          cli::cli_abort(
            "Cell active slot {.val {c_slot}} `code` must be a scalar or `null` (received {typeof(raw_code)}, length {length(raw_code)})."
          )
        }
        if (is.numeric(raw_code) && any(!is.na(raw_code) & !is.finite(raw_code))) {
          cli::cli_abort("Cell category `code` must be finite when numeric.")
        }
        if (length(raw_code) == 1L && !is.na(raw_code[[1L]])) {
          dim_codes_raw[[i]][[c_idx]] <- raw_code[[1L]]
        }

        raw_label <- slot_val[["label", exact = TRUE]]
        if (is.list(raw_label) && !length(raw_label)) {
          raw_label <- NULL
        }
        if (is.list(raw_label) && is.null(names(raw_label)) &&
            length(raw_label) == 1L && !is.list(raw_label[[1L]])) {
          raw_label <- raw_label[[1L]]
        }
        if (is.list(raw_label) || length(raw_label) > 1L ||
            (!is.null(raw_label) && length(raw_label) > 0L &&
             !(is.character(raw_label) ||
               (is.logical(raw_label) && is.na(raw_label))))) {
          cli::cli_abort(
            "Cell active slot {.val {c_slot}} `label` must be a scalar string or `null`."
          )
        }
        if (length(raw_label) == 1L && !is.na(raw_label[[1L]])) {
          dim_values[[c_idx, i]] <- as.character(raw_label[[1L]])
        }
      }
    }

    for (m_idx in seq_along(measures_vec)) {
      m_val <- cell$measures[[measures_vec[[m_idx]]]]
      if (!is.null(m_val) && length(m_val) > 0L && !is.na(m_val[[1L]])) {
        measure_values[[c_idx, m_idx]] <- as.character(m_val[[1L]])
      }
    }
  }

  .coerce_slot_codes <- function(raw_list) {
    n <- length(raw_list)
    present <- which(!vapply(raw_list, is.null, logical(1L)))
    if (length(present) == 0L) {
      return(rep(NA_integer_, n))
    }
    values <- raw_list[present]
    is_text <- vapply(values, is.character, logical(1L))
    if (any(is_text)) {
      out <- rep(NA_character_, n)
      out[present[is_text]] <- unlist(values[is_text], use.names = FALSE)
      out[present[!is_text]] <- .download_code_text(
        unlist(values[!is_text], use.names = FALSE)
      )
    } else {
      numbers <- unlist(values, use.names = FALSE)
      if (all(numbers == floor(numbers) & abs(numbers) <= .Machine$integer.max)) {
        out <- rep(NA_integer_, n)
        out[present] <- as.integer(numbers)
      } else {
        out <- rep(NA_real_, n)
        out[present] <- numbers
      }
    }
    return(out)
  }

  # Validate scalar survey header fields before indexing [[1L]]. JSON
  # parsed with simplifyVector = FALSE yields a present-but-NULL/empty
  # value for `{"field": null}`, which would otherwise throw a raw,
  # uninformative base-R indexing error ("attempt to select less than one
  # element in get1index") instead of a clear validation message.
  .scalar_chr <- function(x, field) {
    if (is.null(x) || length(x) == 0L || is.na(x[[1L]]) ||
        !nzchar(trimws(as.character(x[[1L]])))) {
      cli::cli_abort(
        "Survey {.field {field}} must be a non-empty scalar string."
      )
    }
    trimws(as.character(x[[1L]]))
  }
  pip_id_val       <- .scalar_chr(s$pip_id, "pip_id")
  country_code_val <- .scalar_chr(s$country_code, "country_code")
  welfare_type_val <- .scalar_chr(s$welfare_type, "welfare_type")
  analysis_var_val <- .scalar_chr(s$analysis_var, "analysis_var")

  year_raw <- s$surveyid_year
  year_val <- if (is.null(year_raw) || length(year_raw) == 0L) {
    NA_integer_
  } else {
    suppressWarnings(as.integer(year_raw[[1L]]))
  }
  if (is.na(year_val)) {
    cli::cli_abort(
      "Survey {.field surveyid_year} must be a scalar integer-coercible value."
    )
  }

  pl_raw <- s$poverty_line
  pl_val <- if (is.null(pl_raw) || length(pl_raw) == 0L || is.na(pl_raw[[1L]])) {
    NA_real_
  } else {
    suppressWarnings(as.numeric(pl_raw[[1L]]))
  }
  if (!is.null(pl_raw) && length(pl_raw) > 0L && !is.na(pl_raw[[1L]]) && is.na(pl_val)) {
    cli::cli_abort(
      "Survey {.field poverty_line} must be a finite numeric value when present."
    )
  }

  header_cols <- c(
    "pip_id", "country_code", "surveyid_year",
    "welfare_type", "analysis_var", "poverty_line"
  )
  dim_col_names <- if (length(active_varnames) > 0L) {
    unname(as.vector(rbind(
      paste0(active_varnames, "_code"),
      paste0(active_varnames, "_label")
    )))
  } else {
    character(0L)
  }
  if (anyDuplicated(active_varnames) > 0L || anyDuplicated(dim_col_names) > 0L) {
    cli::cli_abort("Active layout slot `varname` values must be unique.")
  }
  if (anyDuplicated(measures_vec) > 0L) {
    cli::cli_abort("Survey `measures` names must be unique.")
  }
  if (length(intersect(active_varnames, header_cols)) > 0L ||
      length(intersect(dim_col_names, header_cols)) > 0L ||
      length(intersect(measures_vec, header_cols)) > 0L ||
      length(intersect(active_varnames, measures_vec)) > 0L ||
      length(intersect(active_varnames, dim_col_names)) > 0L ||
      length(intersect(dim_col_names, measures_vec)) > 0L) {
    cli::cli_abort(
      "Active layout slot `varname` values (and their `_code`/`_label` columns) and `measures` names must not collide with each other or with the reserved header columns: {.val {header_cols}}."
    )
  }

  cols_list <- list(
    pip_id        = rep(pip_id_val, n_cells),
    country_code  = rep(country_code_val, n_cells),
    surveyid_year = rep(year_val, n_cells),
    welfare_type  = rep(welfare_type_val, n_cells),
    analysis_var  = rep(analysis_var_val, n_cells),
    poverty_line  = rep(pl_val, n_cells)
  )

  for (i in seq_along(active_cell_slots)) {
    v_name <- active_varnames[[i]]
    cols_list[[paste0(v_name, "_code")]]  <- .coerce_slot_codes(dim_codes_raw[[i]])
    cols_list[[paste0(v_name, "_label")]] <- dim_values[, i]
  }

  for (m_idx in seq_along(measures_vec)) {
    cols_list[[measures_vec[[m_idx]]]] <- measure_values[, m_idx]
  }

  list(
    table             = data.table::setDT(cols_list),
    active_cell_slots = active_cell_slots,
    active_varnames   = active_varnames,
    measures_vec      = measures_vec
  )
}

# Preserve numeric identity when a category column must become text.
.download_code_text <- function(x) {
  if (is.character(x)) return(x)
  out <- sprintf("%.17g", x)
  out[is.na(x)] <- NA_character_
  return(out)
}
