# Chapter 3: Apache Spark's Structured APIs

## Core Idea
**Structure unlocks optimization.** RDDs are opaque to Spark — it can't optimize what it can't inspect. DataFrames and Datasets expose schema and intent, letting the **Catalyst optimizer** and **Project Tungsten** generate efficient query plans and compact JVM bytecode.

## Frameworks Introduced

- **RDD's 3 characteristics**: (1) **dependencies**, (2) **partitions** (with locality info), (3) **compute function** `Partition => Iterator[T]`. Foundation but opaque.
- **Catalyst Optimizer — 4 phases** (exam-critical):
  1. **Analysis** — resolve names against the Catalog (columns, tables, functions) → AST
  2. **Logical optimization** — rule-based + cost-based: predicate pushdown, projection pruning, constant folding, Boolean simplification
  3. **Physical planning** — choose physical operators that map to Spark execution engine
  4. **Code generation** — Tungsten emits compact Java bytecode (**whole-stage codegen**: collapses query into a single function, eliminates virtual calls, uses CPU registers)
- **Schema-First Reading**: define schema up front to (a) skip inference job, (b) catch errors early, (c) save scan time on large files.

## Key Concepts

- **DataFrame**: distributed in-memory table with named columns and typed schema. In Scala, `DataFrame = Dataset[Row]`.
- **Dataset**: typed version of DataFrame (JVM languages only — Scala/Java). Python and R have only DataFrames (dynamically typed).
- **Schema**: column names + data types. Define **programmatically** (`StructType` / `StructField`) or via **DDL string** (`"author STRING, title STRING, pages INT"`).
- **Column**: object with public methods. Reference via `col("name")`, `$"name"` (Scala), or just `"name"` in many APIs. `expr("col * 5")` parses an SQL-like expression.
- **Row**: ordered collection of fields; index-access (`row[0]`).
- **Catalog**: internal metadata store (column types, tables, functions). Used in Catalyst's Analysis phase.

## Reference Tables

### Spark Basic Data Types (Python ↔ Scala)

| Spark Type | Python | Scala |
|---|---|---|
| `ByteType` | `int` | `Byte` |
| `IntegerType` | `int` | `Int` |
| `LongType` | `int` | `Long` |
| `FloatType` | `float` | `Float` |
| `DoubleType` | `float` | `Double` |
| `StringType` | `str` | `String` |
| `BooleanType` | `bool` | `Boolean` |
| `DecimalType` | `decimal.Decimal` | `java.math.BigDecimal` |

### Complex / Structured Types

| Type | Python | Scala |
|---|---|---|
| `BinaryType` | `bytearray` | `Array[Byte]` |
| `TimestampType` | `datetime.datetime` | `java.sql.Timestamp` |
| `DateType` | `datetime.date` | `java.sql.Date` |
| `ArrayType(elemType, nullable)` | list/tuple | `Seq` |
| `MapType(keyType, valueType, nullable)` | dict | `Map` |
| `StructType([fields])` | list of `StructField` | `Array[StructField]` |

## Code Examples

```python
# Schema — two equivalent ways
# 1) Programmatic
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, ArrayType
schema = StructType([
    StructField("Id", IntegerType(), False),
    StructField("First", StringType(), False),
    StructField("Campaigns", ArrayType(StringType()), False),
])

# 2) DDL string (preferred — simpler)
schema = "`Id` INT, `First` STRING, `Campaigns` ARRAY<STRING>"

blogs_df = spark.createDataFrame(data, schema)
blogs_df.printSchema()
```

```python
# Read JSON with predefined schema (skip inference)
blogs_df = spark.read.schema(schema).json("blogs.json")
```

```python
# Column expressions — all equivalent ways to reference a column
from pyspark.sql.functions import col, expr, concat

blogs_df.select(expr("Hits * 2"))
blogs_df.select(col("Hits") * 2)
blogs_df.select("Hits")

# Conditional new column
blogs_df.withColumn("BigHitter", expr("Hits > 10000"))

# Sort descending
blogs_df.sort(col("Id").desc())
```

```python
# Inspect the query plan (4 Catalyst stages)
count_mnm_df.explain(True)
# Prints: Parsed → Analyzed → Optimized Logical → Physical Plan
# Look for: Exchange (shuffle), HashAggregate, FileScan, PushedFilters
```

## Mental Models

- **"RDD is opaque, DataFrame is transparent"** — Spark sees structure → optimizes; with RDD lambdas, Spark only sees bytes.
- **"DataFrame = Dataset[Row]"** in Scala. Python has no Dataset because it's dynamically typed.
- **"Always declare schema for large files"** — schema inference launches a full scan job just to figure out types.
- **"`explain(True)` is your friend"** — read the physical plan to see Exchanges (shuffles), pushdowns, joins.

## Anti-patterns

- **Inferring schema on huge files**: triggers an extra job → wasted time.
- **Mixing RDD and DataFrame APIs unnecessarily**: drops to RDD = lose Catalyst optimization.
- **Using `.toPandas()` or `.collect()` for "type safety"**: pulls all data to driver.
- **Reaching for Dataset in Python**: doesn't exist — DataFrame is all you have.

## Key Takeaways

1. **Catalyst's 4 phases** = Analysis → Logical opt → Physical planning → Code generation. Memorize the order.
2. Schema can be defined **programmatically** (`StructType`) or via **DDL string** — both are equivalent; DDL is simpler.
3. **Whole-stage code generation** (Tungsten) collapses a query stage into a single JVM function for CPU efficiency.
4. `DataFrame == Dataset[Row]` in Scala; Python only has DataFrames.
5. `explain(True)` reveals Parsed/Analyzed/Optimized/Physical plans — read these to debug performance.
6. RDD's 3 characteristics: **dependencies, partitions, compute function**.

## Connects To
- **Ch 4**: DataFrameReader/Writer for built-in sources (Parquet, JSON, CSV, ORC, Avro)
- **Ch 6**: Datasets and the encoder system (Tungsten in depth)
- **Ch 7**: Reading physical plans for tuning
- **Exam Sec 1 + Sec 3**: DataFrame vs Dataset, schemas, expressions, sorting, dropping/renaming columns
