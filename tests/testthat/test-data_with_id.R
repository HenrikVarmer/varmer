test_that("create_data_matrix_with_ID spreads values into wide columns", {
  df <- data.frame(
    id = c(1, 1, 2),
    term = c("a", "b", "a"),
    n = c(3, 1, 5),
    stringsAsFactors = FALSE
  )
  out <- as.data.frame(
    create_data_matrix_with_ID(df, colcol = "term", value = "n")
  )

  expect_equal(sort(names(out)), c("a", "b", "id"))
  expect_equal(nrow(out), 2)

  row1 <- out[out$id == 1, ]
  expect_equal(row1$a, 3)
  expect_equal(row1$b, 1)

  # Missing combination (id 2, term b) is filled with 0.
  row2 <- out[out$id == 2, ]
  expect_equal(row2$a, 5)
  expect_equal(row2$b, 0)
})

test_that("create_data_matrix_with_ID validates inputs", {
  expect_error(create_data_matrix_with_ID(1:3, "a", "b"), "data.frame")
})
