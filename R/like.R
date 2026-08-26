#' Pattern-matching infix operator
#'
#' A small convenience operator that tests whether the elements of a character
#' vector match a regular expression pattern. It is a thin, readable wrapper
#' around [base::grepl()].
#'
#' @param a A character vector (the values to test).
#' @param b A length-one character string giving the regular expression to look
#'   for in each element of `a`.
#'
#' @return A logical vector the same length as `a`, `TRUE` where the pattern
#'   `b` is found.
#'
#' @examples
#' c("apple", "banana", "cherry") %like% "an"
#' #> [1] FALSE  TRUE FALSE
#'
#' fruit <- c("apple", "apricot", "banana")
#' fruit[fruit %like% "^ap"]
#' #> [1] "apple"   "apricot"
#'
#' @name grapes-like-grapes
#' @export
`%like%` <- function(a, b) {
  grepl(pattern = b, x = a)
}
