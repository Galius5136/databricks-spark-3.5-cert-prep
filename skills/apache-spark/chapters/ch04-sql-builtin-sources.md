# Chapter 4: Spark SQL and DataFrames — Built-in Data Sources

## Core Idea
Spark SQL is the **unified engine** behind DataFrames; you can query data through `spark.sql(...)` or the DataFrame API — same Catalyst journey, same bytecode. `DataFrameReader` and `DataFrameWriter` are the standard read/write surfaces. Master **save modes**, **managed vs unmanaged tables**, and **temp views vs global temp views** — all show up on the exam.

## Frameworks Introduced

- **`DataFrameReader` pattern**: `spark.read.format(...).option(...).schema(...).load(path)`
- **`DataFrameWriter` pattern**: `df.write.format(...).option(...).mode(...).partitionBy(...).save(path)` or `.saveAsTable(name)`
- **Tables-and-Views model**: managed tables (data + metadata owned by Spark) vs unmanaged (metadata only); temp views (session-scoped) vs global temp views (cross-session in same app, prefixed `global_temp.`).

## Key Concepts

- **`spark.sql("...")`**: returns a DataFrame; can be chained with DataFrame API ops.
- **Temp view**: `df.createOrReplaceTempView("name")` — visible only to the current SparkSession; gone when app ends.
- **Global temp view**: `df.createOrReplaceGlobalTempView("name")` — visible across SparkSessions in the same app; query as `global_temp.name`.
- **Managed table**: Spark owns metadata AND data. `DROP TABLE` deletes both.
- **Unmanaged table**: Spark owns metadata only; you manage the files. `DROP TABLE` removes only metadata.
- **Metastore**: defaults to Hive metastore at `/user/hive/warehouse`; override with `spark.sql.warehouse.dir`.
- **Catalog API**: `spark.catalog.listDatabases()`, `listTables()`, `listColumns(table)`.
- **Parquet**: default format (`spark.sql.sources.default`) — columnar, compressed, schema-self-describing.

## Reference Tables

### Save Modes (exam-critical — Question 1 on sample exam)

| Mode | Behavior |
|---|---|
| `"overwrite"` / `SaveMode.Overwrite` | **Replace** existing data at path |
| `"append"` / `SaveMode.Append` | **Add** to existing data |
| `"ignore"` / `SaveMode.Ignore` | Silently skip if target exists |
| `"error"` / `"errorifexists"` (default) / `SaveMode.ErrorIfExists` | Throw exception if exists |

### DataFrameReader — common args

| Method | Values |
|---|---|
| `format()` | `"parquet"` (default), `"csv"`, `"json"`, `"orc"`, `"avro"`, `"jdbc"`, `"text"` |
| `option("mode", …)` | `PERMISSIVE` (default), `FAILFAST`, `DROPMALFORMED` |
| `option("inferSchema", …)` | `true` / `false` (CSV/JSON) |
| `option("header", …)` | `true` / `false` (CSV) |
| `schema(...)` | DDL string or `StructType` |
| `load(path)` | path; may be omitted if set via `option("path", ...)` |

### Temp View vs Global Temp View

| | Temp View | Global Temp View |
|---|---|---|
| Scope | Single `SparkSession` | All `SparkSession`s in the same app |
| Query syntax | `SELECT * FROM v` | `SELECT * FROM global_temp.v` |
| Created via | `createOrReplaceTempView` | `createOrReplaceGlobalTempView` |
| Drop via | `spark.catalog.dropTempView` | `spark.catalog.dropGlobalTempView` |

## Code Examples

```python
# Read CSV with schema + temp view + SQL query
csv_file = "/path/departuredelays.csv"
schema = "date STRING, delay INT, distance INT, origin STRING, destination STRING"

df = (spark.read.format("csv")
      .option("header", "true")
      .schema(schema)
      .load(csv_file))
df.createOrReplaceTempView("us_delay_flights_tbl")

spark.sql("""SELECT distance, origin, destination
             FROM us_delay_flights_tbl
             WHERE distance > 1000
             ORDER BY distance DESC""").show(10)
```

```python
# Write — partitioned + overwrite (sample exam Q1)
(df.write
   .mode("overwrite")
   .partitionBy("country")
   .parquet("/data/output"))
```

```python
# Managed table — Spark owns data + metadata
spark.sql("CREATE DATABASE learn_spark_db")
spark.sql("USE learn_spark_db")
flights_df.write.saveAsTable("managed_us_delay_flights_tbl")

# Unmanaged table — Spark owns metadata only; data stays at your path
(flights_df.write
   .option("path", "/tmp/data/us_flights_delay")
   .saveAsTable("us_delay_flights_tbl"))
```

```python
# Temp view vs global temp view
df_sfo.createOrReplaceTempView("sfo_view")              # session only
df_sfo.createOrReplaceGlobalTempView("sfo_global_view") # cross-session in app

spark.sql("SELECT * FROM sfo_view")
spark.sql("SELECT * FROM global_temp.sfo_global_view")  # note prefix
```

```python
# Catalog introspection
spark.catalog.listDatabases()
spark.catalog.listTables()
spark.catalog.listColumns("us_delay_flights_tbl")

# Cache a SQL table
spark.sql("CACHE [LAZY] TABLE us_delay_flights_tbl")
spark.sql("UNCACHE TABLE us_delay_flights_tbl")
```

```sql
-- SQL CASE clause on temp view
SELECT delay, origin, destination,
  CASE
    WHEN delay > 360 THEN 'Very Long Delays'
    WHEN delay > 120 AND delay < 360 THEN 'Long Delays'
    WHEN delay > 60  AND delay < 120 THEN 'Short Delays'
    WHEN delay > 0   AND delay < 60  THEN 'Tolerable Delays'
    WHEN delay = 0 THEN 'No Delays'
    ELSE 'Early'
  END AS Flight_Delays
FROM us_delay_flights_tbl
ORDER BY origin, delay DESC
```

## Mental Models

- **"`spark.sql()` and DataFrame API are interchangeable"** — same Catalyst plan, same perf. Pick whichever reads better.
- **"Parquet is the default for a reason"** — columnar, compressed, schema in footer, predicate pushdown works.
- **"Managed = Spark owns it; unmanaged = you own the data"** — drop semantics differ.
- **"Global temp views need the `global_temp.` prefix"** — easy gotcha.

## Anti-patterns

- **Forgetting `partitionBy` with `overwrite`** — sample exam Q1: `df.write.mode("overwrite").partitionBy("country").parquet(...)` is the correct form.
- **Inferring schema on large files repeatedly**: spawns an extra scan job. Use DDL schema instead.
- **Querying global temp view without `global_temp.` prefix**: throws "table not found".
- **`DROP TABLE` on managed table assuming files are safe**: managed = data deleted too.

## Key Takeaways

1. `DataFrameReader` and `DataFrameWriter` follow a uniform fluent pattern — memorize it.
2. **Save modes**: `overwrite`, `append`, `ignore`, `error` (default `errorifexists`).
3. **Managed vs unmanaged tables**: drop semantics differ; Spark owns data only in managed.
4. **Temp vs global temp views**: global needs the `global_temp.` prefix.
5. Parquet is default — schema is self-describing in metadata.
6. `partitionBy("col")` on write creates partitioned directories — `.../col=val/...`.

## Connects To
- **Ch 5**: External data sources (JDBC, Avro, ORC, image), advanced SQL
- **Ch 7**: Caching, persistence, predicate pushdown
- **Exam Sec 2**: SQL, sources, save modes, partitioning by column, temp views
