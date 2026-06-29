test_that("JSD is zero for identical distributions", {
  p <- c(0.2, 0.3, 0.5)
  expect_equal(JensenShannonDivergence(p, p), 0)
})

test_that("JSD is symmetric", {
  p <- c(0.1, 0.4, 0.5)
  q <- c(0.6, 0.1, 0.3)
  expect_equal(
    JensenShannonDivergence(p, q),
    JensenShannonDivergence(q, p)
  )
})

test_that("JSD is non-negative and bounded by log(2)", {
  p <- c(1, 0)
  q <- c(0, 1)
  d <- JensenShannonDivergence(p, q)
  expect_gte(d, 0)
  expect_lte(d, log(2) + 1e-12)
  # Two disjoint distributions reach the upper bound log(2).
  expect_equal(d, log(2))
})

test_that("JSD normalises unnormalised counts", {
  expect_equal(
    JensenShannonDivergence(c(2, 2), c(1, 1)),
    0
  )
  expect_equal(
    JensenShannonDivergence(c(10, 30), c(1, 3)),
    JensenShannonDivergence(c(0.25, 0.75), c(0.25, 0.75))
  )
})

test_that("JSD validates input lengths and signs", {
  expect_error(JensenShannonDivergence(c(0.5, 0.5), c(1)), "same length")
  expect_error(JensenShannonDivergence(c(-1, 2), c(0.5, 0.5)), "non-negative")
})

test_that("JSD_by_row applies the divergence row-wise", {
  v <- c(0.5, 0.5)
  m <- rbind(c(0.5, 0.5), c(1, 0), c(0, 1))
  res <- JSD_by_row(v, m)

  expect_length(res, 3)
  expect_equal(res[[1]], 0)
  expect_equal(res[[2]], JensenShannonDivergence(c(1, 0), v))
})
