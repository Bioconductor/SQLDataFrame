# Tests the basic functions of a SQLColumnSeed.
# library(testthat); library(SQLDataFrame); source("setup.R"); source("test_SQLColumnSeed.R")

for (tp in c("sqlite", "duckdb")) {
    pth <- switch(tp,
                  sqlite = tf,
                  duckdb = tf1)
    x <- SQLColumnSeed(pth, dbtype = tp, table = "mtcars", column="wt")
    y <- DelayedArray(x)
    
    test_that("basic methods work as expected for a SQLColumnSeed", {
        expect_s4_class(y, "SQLColumnVector")
        expect_identical(length(y), nrow(example_df))
        expect_identical(type(y), typeof(example_df$wt))
        expect_identical(as.vector(y), example_df$wt)
    })
    
    test_that("extraction methods work as expected for a SQLColumnSeed", {
        keep <- seq(1, length(y), by=2)
        expect_identical(as.vector(extract_array(y, list(keep))), example_df$wt[keep])
        
        ## Not sorted.
        keep <- sample(length(y))
        expect_identical(as.vector(extract_array(y, list(keep))), example_df$wt[keep])
        
        ## duplicates
        keep <- c(1,2,3,1,3,5,2,4,6)
        expect_identical(as.vector(extract_array(y, list(keep))), example_df$wt[keep])

        ## Reversed order, deterministically: with duplicate values in the
        ## underlying column (e.g. 'wt' has two rows equal to 3.44 and two
        ## equal to 3.57 in mtcars), a row-numbering scheme based on the
        ## values themselves (rather than row position) can silently
        ## assign the wrong row to a requested index whenever it lands on
        ## a duplicated value. See
        ## https://github.com/Bioconductor/SQLDataFrame/issues/10
        keep <- rev(seq_len(length(y)))
        expect_identical(as.vector(extract_array(y, list(keep))), example_df$wt[keep])
    })
}

test_that("backend-specific ColumnSeed or ColumnVector constructor works", {
    ## SQLite backend
    x1 <- SQLiteColumnSeed(pth, "mtcars", "mpg")
    y1 <- SQLiteColumnVector(x1)
    expect_s4_class(x1, "SQLiteColumnSeed")
    expect_s4_class(y1, "SQLiteColumnVector")
    
    ## DuckDB backend
    x2 <- DuckDBColumnSeed(pth, "mtcars", "mpg")
    y2 <- DuckDBColumnVector(x2)
    expect_s4_class(x2, "DuckDBColumnSeed")
    expect_s4_class(y2, "DuckDBColumnVector")
})    

