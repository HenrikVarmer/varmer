# varmer

> A collection of my often used functions

<!-- badges: start -->
[![R-CMD-check](https://github.com/HenrikVarmer/varmer/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/HenrikVarmer/varmer/actions/workflows/R-CMD-check.yaml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE.md)
<!-- badges: end -->

`varmer` packages up a handful of small utility functions that I keep reaching
for: reshaping data, rounding data frames, readable pattern matching, computing
Jensen-Shannon divergence, and upserting database tables. Each one is fully
documented and tested.

## Installation

Install the development version from GitHub:

```r
# install.packages("devtools")
devtools::install_github("HenrikVarmer/varmer")
```

## Functions

| Function | What it does |
| --- | --- |
| `round_df()` | Round every numeric column of a data frame to a number of digits. |
| `%like%` | Infix operator: does a character vector match a regex pattern? |
| `JensenShannonDivergence()` | Jensen-Shannon divergence between two probability distributions. |
| `JSD_by_row()` | JSD of a reference vector against every row of a matrix. |
| `create_data_matrix_with_ID()` | Spread a long data frame into a wide, ID-keyed matrix. |
| `updateTable()` | Upsert (`MERGE`) a database table from a data frame. |

## Usage

```r
library(varmer)

# Round numeric columns, leave the rest alone
round_df(data.frame(id = "a", x = 1.23456), digits = 2)
#>   id    x
#> 1  a 1.23

# Readable pattern matching
c("apple", "banana") %like% "an"
#> [1] FALSE  TRUE

# Jensen-Shannon divergence (symmetric, 0 for identical inputs)
JensenShannonDivergence(c(0.5, 0.5), c(0.9, 0.1))
#> [1] 0.1017492

# JSD of one distribution against every row of a matrix
JSD_by_row(c(0.5, 0.5), rbind(c(0.5, 0.5), c(0.9, 0.1)))

# Reshape long -> wide, filling gaps with 0
df <- data.frame(id = c(1, 1, 2), term = c("a", "b", "a"), n = c(3, 1, 5))
create_data_matrix_with_ID(df, colcol = "term", value = "n")

# Upsert a data frame into dbo.events (requires a live DBI connection)
# updateTable(con, my_data, schema = "dbo", table = "events")
```

## License

MIT (c) 2019 Henrik Varmer. See [LICENSE.md](LICENSE.md).
