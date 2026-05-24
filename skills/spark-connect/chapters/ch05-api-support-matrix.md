# Chapter 5: API Support Matrix — What Works, What Doesn't

> **Version scope**: Spark 3.5.7 official docs.

## Core Idea
Spark Connect deliberately drops the **low-level, non-declarative** corner of the Spark API. The DataFrame API and friends work; **RDD** and **SparkContext** do not. PySpark hit basic support in 3.4; Scala caught up to nearly full coverage in **3.5**.

## PySpark — Spark 3.5 support

### ✅ Supported (since 3.4)
- **`DataFrame`** API — full coverage
- **`pyspark.sql.functions`** — built-in functions
- **`Column`** operations
- **`SparkSession`** — the Connect-flavored session class (`pyspark.sql.connect.session.SparkSession`)

### ❌ NOT supported over Spark Connect
- **`RDD`** (no resilient distributed dataset surface)
- **`SparkContext`** (no `spark.sparkContext.parallelize(...)`, no `sc.broadcast(...)` via this path, etc.)
- Any API that requires reaching into the driver JVM directly

### Verifying an API is supported
Each entry in the PySpark API reference is **labeled "Supports Spark Connect"** if it works. Check before migrating:
> https://spark.apache.org/docs/3.5.7/api/python/reference/index.html

## Scala — Spark 3.5 support (the big upgrade vs 3.4)

### ✅ Supported (since 3.5)
- **`Dataset`** API (typed counterpart to DataFrame)
- **`org.apache.spark.sql.functions`**
- **`Column`** operations
- **`Catalog`** (`org.apache.spark.sql.catalog.Catalog`) — list/create/drop tables, etc.
- **`KeyValueGroupedDataset`** — typed grouped operations
- **`SparkSession`** — Connect-flavored session

### ✅ User-Defined Functions
- **By default** in the `spark-connect-repl` shell.
- In **standalone apps**, you need `registerClassFinder` + `addArtifact` (see Ch 4).

### ✅ Streaming (majority of API since 3.5)
- `DataStreamReader`
- `DataStreamWriter`
- `StreamingQuery`
- `StreamingQueryListener`

### ❌ NOT supported (Scala)
- **`RDD`**
- **`SparkContext`**

## Side-by-side: 3.4 vs 3.5

| Surface | Spark 3.4 | **Spark 3.5** |
|---|---|---|
| PySpark DataFrame/Functions/Column | ✅ | ✅ |
| PySpark RDD/SparkContext | ❌ | ❌ |
| Scala Dataset | partial | ✅ full |
| Scala Catalog | – | ✅ |
| Scala KeyValueGroupedDataset | – | ✅ |
| Scala UDFs in shell | – | ✅ |
| Streaming API (Scala) | – | ✅ majority |

## What "RDD not supported" means in practice

If your existing PySpark codebase does any of these, it **won't run over Spark Connect** without rewriting to DataFrame:
- `df.rdd.map(...)` / `df.rdd.flatMap(...)`
- `spark.sparkContext.parallelize([...])`
- `spark.sparkContext.broadcast(value)`
- `spark.sparkContext.accumulator(0)`
- Anything from `pyspark.RDD` directly

The good news: every common RDD pattern has a DataFrame equivalent — `withColumn`, `groupBy`, `agg`, `select`, etc. Spark Connect's premise is that you should already be using these.

## ⚠ Post-3.5 enhancements (do not study for the 3.5 exam)

- ⚠️ **Spark 4.0** added more streaming APIs over Connect (e.g., expanded `foreachBatch` semantics in some scenarios). Not in 3.5.
- ⚠️ **Spark 4.0** introduced clients in Go, Rust, Swift. Not in 3.5.
- ⚠️ **Spark 4.0** added `spark.api.mode=connect` and `spark.remote=local[*]`. Not in 3.5.

## Key Takeaways

1. **DataFrame API + Functions + Column work**; **RDD and SparkContext don't**.
2. **PySpark**: usable since 3.4. **Scala**: nearly full coverage since 3.5.
3. **3.5 milestone** for Scala: Dataset, Catalog, KeyValueGroupedDataset, majority of Streaming, UDFs (in shell).
4. PySpark API docs label supported APIs with **"Supports Spark Connect"** — always your authoritative check.
5. The class for Connect's session in PySpark is `pyspark.sql.connect.session.SparkSession` (distinct from classic `pyspark.sql.session.SparkSession`).

## Sources used
- https://spark.apache.org/docs/3.5.7/spark-connect-overview.html (supported/unsupported tables for both languages)
- https://www.databricks.com/blog/2023/04/18/spark-connect-available-apache-spark.html (3.4 baseline)
