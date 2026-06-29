#' Update a database table using an "upsert" (MERGE) strategy
#'
#' Writes the contents of a data frame to a staging table and then runs a SQL
#' Server style `MERGE` so that matching rows are updated, new rows are inserted
#' and (optionally) rows missing from the source are deleted. Primary-key and
#' value columns are discovered from `INFORMATION_SCHEMA`, so only the data
#' frame and the target table need to be supplied.
#'
#' @param con An open \pkg{DBI} connection (for example an ODBC connection to
#'   SQL Server).
#' @param df A `data.frame` whose rows should be upserted into the target table.
#' @param schema The schema the table resides in, e.g. `"dbo"`.
#' @param table The (unqualified) table name, e.g. `"events"`.
#' @param delete Logical. If `TRUE`, rows present in the target but not in the
#'   source are deleted (`WHEN NOT MATCHED BY SOURCE THEN DELETE`). Defaults to
#'   `FALSE`.
#' @param verbose Logical. If `TRUE`, the discovered key and value columns are
#'   printed via [base::message()]. Defaults to `FALSE`.
#'
#' @return Invisibly, the SQL `MERGE` statement that was executed, as a single
#'   character string.
#'
#' @details A temporary table named `<schema>.<table>_temp` is created (and
#'   truncated at the end) to stage the data before the merge. The columns
#'   `SysStart` and `SysEnd` are treated as system-versioning columns and are
#'   never written to.
#'
#' @examples
#' \dontrun{
#' con <- DBI::dbConnect(odbc::odbc(), "my-dsn")
#' updateTable(con, my_data, schema = "dbo", table = "events")
#' }
#'
#' @importFrom DBI Id dbWriteTable dbGetQuery dbExecute
#' @export
updateTable <- function(con, df, schema, table, delete = FALSE, verbose = FALSE) {
  if (!is.data.frame(df)) {
    stop("`df` must be a data.frame.", call. = FALSE)
  }
  stopifnot(
    is.character(schema), length(schema) == 1L,
    is.character(table), length(table) == 1L,
    is.logical(delete), length(delete) == 1L
  )

  tablename <- paste(schema, table, sep = ".")

  table_id <- DBI::Id(
    schema = schema,
    table  = paste(table, "temp", sep = "_")
  )

  DBI::dbWriteTable(
    conn      = con,
    name      = table_id,
    value     = df,
    overwrite = TRUE,
    append    = FALSE
  )

  column_query <- function(info_table) {
    paste0(
      "select COLUMN_NAME from INFORMATION_SCHEMA.", info_table,
      " where TABLE_NAME = '", table, "' and TABLE_SCHEMA = '", schema, "'"
    )
  }

  keys <- DBI::dbGetQuery(con, column_query("CONSTRAINT_COLUMN_USAGE"))$COLUMN_NAME
  values <- DBI::dbGetQuery(con, column_query("COLUMNS"))$COLUMN_NAME
  values <- setdiff(values, c(keys, "SysStart", "SysEnd"))

  if (verbose) {
    message("Keys: ", paste(keys, collapse = ", "))
    message("Values: ", paste(values, collapse = ", "))
  }

  delete_clause <- if (isTRUE(delete)) {
    " WHEN NOT MATCHED BY SOURCE THEN DELETE"
  } else {
    ""
  }

  truncate <- paste0("TRUNCATE TABLE ", tablename, "_temp;")
  statement <- paste0(
    "MERGE INTO ", tablename, " as t",
    " Using ", tablename, "_temp", " as s",
    " on ", paste0("t.", keys, "=", "s.", keys, collapse = " and "),
    " WHEN MATCHED THEN ",
    " UPDATE SET ", paste0("t.", values, "=", "s.", values, collapse = ", "),
    " When not matched by target then ",
    " Insert (", paste0(c(keys, values), collapse = ","), ")",
    " VALUES (", paste0(c(paste0("s.", keys), paste0("s.", values)), collapse = ","), ")",
    delete_clause, ";",
    truncate
  )
  DBI::dbExecute(con, statement)
  invisible(statement)
}
