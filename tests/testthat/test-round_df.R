test_that("round_df rounds numeric columns to the requested digits", {
  df <- data.frame(
    id = c("a", "b"),
    x = c(1.23456, 2.34567),
    y = c(10.9876, 20.1234),
    stringsAsFactors = FALSE
  )
  out <- round_df(df, digits = 2)

  expect_equal(out$x, c(1.23, 2.35))
  expect_equal(out$y, c(10.99, 20.12))
})

test_that("round_df leaves non-numeric columns untouched", {
  df <- data.frame(
    id = c("a", "b"),
    x = c(1.111, 2.222),
    stringsAsFactors = FALSE
  )
  out <- round_df(df, digits = 1)

  expect_identical(out$id, df$id)
  expect_true(is.character(out$id))
})

test_that("round_df preserves shape and column names", {
  df <- data.frame(a = 1.5, b = "x", c = 2.5, stringsAsFactors = FALSE)
  out <- round_df(df, digits = 0)

  expect_equal(dim(out), dim(df))
  expect_equal(names(out), names(df))
})

test_that("round_df validates its inputs", {
  expect_error(round_df(1:10, 2), "data.frame")
  expect_error(round_df(data.frame(x = 1), "two"), "single non-missing number")
})
