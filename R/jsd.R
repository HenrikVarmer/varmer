#' Jensen-Shannon divergence between two probability distributions
#'
#' Computes the Jensen-Shannon divergence (JSD) between two discrete probability
#' distributions `p` and `q`. The JSD is a symmetric, smoothed and bounded
#' variant of the Kullback-Leibler divergence. Using the natural logarithm (as
#' here) it is bounded between `0` and `log(2)`; it is `0` if and only if the
#' two distributions are identical.
#'
#' @param p,q Numeric vectors of the same length holding probability masses.
#'   They should be non-negative; each is normalised to sum to one internally so
#'   that unnormalised counts can be supplied as well.
#'
#' @return A single non-negative numeric value, the Jensen-Shannon divergence
#'   between `p` and `q` (in nats, i.e. using the natural logarithm).
#'
#' @details Terms in which a probability is zero contribute zero to the sum, as
#'   is conventional for `0 * log(0)`.
#'
#' @examples
#' p <- c(0.5, 0.5)
#' q <- c(0.9, 0.1)
#' JensenShannonDivergence(p, q)
#'
#' # Identical distributions give zero
#' JensenShannonDivergence(p, p)
#'
#' @export
JensenShannonDivergence <- function(p, q) {
  if (!is.numeric(p) || !is.numeric(q)) {
    stop("`p` and `q` must be numeric vectors.", call. = FALSE)
  }
  if (length(p) != length(q)) {
    stop("`p` and `q` must have the same length.", call. = FALSE)
  }
  if (any(p < 0) || any(q < 0)) {
    stop("`p` and `q` must be non-negative.", call. = FALSE)
  }

  sp <- sum(p)
  sq <- sum(q)
  if (sp == 0 || sq == 0) {
    stop("`p` and `q` must each have a positive sum.", call. = FALSE)
  }
  p <- p / sp
  q <- q / sq

  m <- 0.5 * (p + q)
  0.5 * (.kl(p, m) + .kl(q, m))
}

# Kullback-Leibler divergence helper that treats 0 * log(0/x) as 0.
.kl <- function(a, b) {
  idx <- a > 0
  sum(a[idx] * log(a[idx] / b[idx]))
}

#' Jensen-Shannon divergence of a vector against every row of a matrix
#'
#' Applies [JensenShannonDivergence()] between a reference distribution `v` and
#' each row of a matrix (or data frame) of distributions.
#'
#' @param v A numeric vector holding the reference probability distribution.
#' @param data A matrix or data frame whose rows are probability distributions,
#'   each of the same length as `v`.
#'
#' @return A numeric vector with one Jensen-Shannon divergence per row of
#'   `data`.
#'
#' @examples
#' v <- c(0.5, 0.5)
#' m <- rbind(c(0.5, 0.5), c(0.9, 0.1), c(0.1, 0.9))
#' JSD_by_row(v, m)
#'
#' @seealso [JensenShannonDivergence()]
#' @export
JSD_by_row <- function(v, data) {
  apply(data, 1, JensenShannonDivergence, v)
}
