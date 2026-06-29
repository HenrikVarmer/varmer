#' Round the numeric columns of a data frame
#'
#' Rounds every numeric column of a data frame to a given number of decimal
#' places while leaving non-numeric columns (factors, characters, dates, ...)
#' untouched.
#'
#' @param x A `data.frame`.
#' @param digits Integer indicating the number of decimal places to round to.
#'   Passed on to [base::round()].
#'
#' @return A `data.frame` of the same shape as `x` with its numeric columns
#'   rounded to `digits` decimal places.
#'
#' @examples
#' df <- data.frame(
#'   id = c("a", "b"),
#'   x = c(1.23456, 2.34567),
#'   y = c(10.9876, 20.1234)
#' )
#' round_df(df, digits = 2)
#'
#' @export
round_df <- function(x, digits) {
  if (!is.data.frame(x)) {
    stop("`x` must be a data.frame.", call. = FALSE)
  }
  if (length(digits) != 1L || !is.numeric(digits) || is.na(digits)) {
    stop("`digits` must be a single non-missing number.", call. = FALSE)
  }

  numeric_columns <- vapply(x, is.numeric, logical(1))
  x[numeric_columns] <- round(x[numeric_columns], digits)
  x
}
