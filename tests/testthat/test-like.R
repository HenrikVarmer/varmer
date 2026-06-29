test_that("%like% matches a literal substring", {
  expect_equal(
    c("apple", "banana", "cherry") %like% "an",
    c(FALSE, TRUE, FALSE)
  )
})

test_that("%like% understands regular expressions", {
  fruit <- c("apple", "apricot", "banana")
  expect_equal(fruit %like% "^ap", c(TRUE, TRUE, FALSE))
})

test_that("%like% returns a logical vector the length of the input", {
  x <- c("a", "b", "c", "d")
  res <- x %like% "z"
  expect_type(res, "logical")
  expect_length(res, length(x))
  expect_false(any(res))
})
