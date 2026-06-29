#' Reshape a long data frame into a wide ID-keyed matrix
#'
#' Turns a long-format data frame into a wide one by spreading the values of one
#' column across new columns named after the levels of a key column. Remaining
#' columns (such as an ID column) are kept as row identifiers. Missing
#' combinations are filled with `0`, which is convenient when building
#' document-term style matrices.
#'
#' This is a thin, modern wrapper around [tidyr::pivot_wider()] (it replaces the
#' deprecated `tidyr::spread_()` used in earlier versions).
#'
#' @param df_in A long-format `data.frame`.
#' @param colcol A length-one character string: the name of the column whose
#'   values become the new column names.
#' @param value A length-one character string: the name of the column holding
#'   the values to place in the new columns.
#' @param colrow Optional character vector of column names to keep as row
#'   identifiers. When `NULL` (the default) every column other than `colcol` and
#'   `value` is kept, reproducing the original behaviour.
#'
#' @return A wide `data.frame` with one column per distinct value of `colcol`
#'   and missing entries filled with `0`.
#'
#' @examples
#' df <- data.frame(
#'   id = c(1, 1, 2),
#'   term = c("a", "b", "a"),
#'   n = c(3, 1, 5)
#' )
#' create_data_matrix_with_ID(df, colcol = "term", value = "n")
#'
#' @importFrom tidyr pivot_wider
#' @importFrom tidyselect all_of
#' @export
create_data_matrix_with_ID <- function(df_in, colcol, value, colrow = NULL) {
  if (!is.data.frame(df_in)) {
    stop("`df_in` must be a data.frame.", call. = FALSE)
  }
  stopifnot(
    is.character(colcol), length(colcol) == 1L,
    is.character(value), length(value) == 1L
  )

  id_cols <- if (is.null(colrow)) {
    setdiff(names(df_in), c(colcol, value))
  } else {
    colrow
  }

  tidyr::pivot_wider(
    df_in,
    id_cols     = tidyselect::all_of(id_cols),
    names_from  = tidyselect::all_of(colcol),
    values_from = tidyselect::all_of(value),
    values_fill = 0
  )
}
