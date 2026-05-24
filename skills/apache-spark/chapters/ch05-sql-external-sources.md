# Chapter 5: Spark SQL and DataFrames — External Sources

## Core Idea
Spark SQL extends beyond built-in formats to **JDBC databases, Hive, BI tools** (Tableau, Beeline, Thrift). This chapter also covers **UDFs (regular + Pandas)**, **joins**, **window functions**, and **DataFrame modifications** (`withColumn`, `drop`, `withColumnRenamed`) — bread-and-butter exam topics.

## Frameworks Introduced

- **UDF lifecycle**: define → `spark.udf.register("name", fn, returnType)` → use in SQL or DataFrame. UDFs are **per-session**, not persisted in the metastore.
- **Pandas UDFs (vectorized)**: use Apache Arrow + Pandas Series/DataFrame for batch transfer between JVM and Python. **Much faster** than row-by-row PySpark UDFs.
- **JDBC Partition Strategy**: `numPartitions` + `partitionColumn` + `lowerBound` + `upperBound` = parallel reads via stride-based queries. Critical for large JDBC reads.

## Key Concepts

- **UDF**: arbitrary Python/Scala function callable from SQL. **Opaque to Catalyst** → no optimization.
- **Pandas UDF (`@pandas_udf`)**: vectorized; operates on Series, not scalars. Arrow eliminates pickle overhead.
- **Pandas Function API** (Spark 3.0+): `applyInPandas`, `mapInPandas`, etc. — apply local Pandas fn to grouped/mapped DataFrame.
- **Higher-Order Functions**: `transform`, `filter`, `exists`, `reduce`, `aggregate` on array columns (avoid `explode → udf → collect_list` patterns).
- **Window function**: computes value per row using a **window** (range/group of rows). Examples: `rank`, `dense_rank`, `row_number`, `lag`, `lead`.
- **Inner join** (default), plus: `cross, outer, full, full_outer, left, left_outer, right, right_outer, left_semi, left_anti`.
- **Pivot**: rotate values of one column into multiple columns with aggregation.
- **Date/time functions**: parsing (`to_date`, `to_timestamp`), formatting (`date_format`), Unix epoch ↔ string (`unix_timestamp`, `from_unixtime`), component extraction (`year`, `month`, `dayofmonth`, `hour`, …), arithmetic (`date_add`, `datediff`, `months_between`). Exam Sec 3.4 specifically tests these.

## Reference Tables

### Join Types

| Join type | Returns |
|---|---|
| `inner` (default) | rows with matching key in both |
| `outer` / `full` / `full_outer` | all rows; nulls where no match |
| `left` / `left_outer` | all left rows; nulls on right side when no match |
| `right` / `right_outer` | all right rows; nulls on left when no match |
| `left_semi` | rows in left where key exists in right (no right columns added) |
| `left_anti` | rows in left where key **does not** exist in right |
| `cross` | Cartesian product |

### Window Functions

| Category | Functions |
|---|---|
| Ranking | `rank()`, `dense_rank()`, `percent_rank()`, `ntile()`, `row_number()` |
| Analytic | `cume_dist()`, `first_value()`, `last_value()`, `lag()`, `lead()` |

### JDBC Partitioning Options

| Option | Purpose |
|---|---|
| `numPartitions` | max parallel JDBC connections / partitions |
| `partitionColumn` | numeric/date/timestamp column for stride |
| `lowerBound` | min value for stride boundary |
| `upperBound` | max value for stride boundary |

### Date/Time Functions (exam Sec 3.4)

| Category | Function | Purpose |
|---|---|---|
| **Parse string → date** | `to_date(col, fmt)` | String → `DateType` |
| **Parse string → timestamp** | `to_timestamp(col, fmt)` | String → `TimestampType` |
| **Format date → string** | `date_format(col, fmt)` | Date/timestamp → formatted string |
| **Epoch ↔ string** | `unix_timestamp(col, fmt)` | String → Unix epoch seconds (long) |
| **Epoch ↔ string** | `from_unixtime(col, fmt)` | Unix epoch (long) → string |
| **Component extract** | `year`, `month`, `dayofmonth`, `dayofweek`, `dayofyear`, `weekofyear`, `quarter`, `hour`, `minute`, `second` | Extract part of a date/timestamp |
| **Current** | `current_date()`, `current_timestamp()` | "now" |
| **Arithmetic** | `date_add(start, n)`, `date_sub(start, n)` | Add/subtract `n` days |
| **Arithmetic** | `datediff(end, start)` | Difference in days |
| **Arithmetic** | `months_between(end, start)`, `add_months(start, n)` | Month-level arithmetic |
| **Boundary** | `last_day(date)`, `next_day(date, dayofweek)` | Period boundaries |
| **Truncate** | `trunc(date, fmt)`, `date_trunc(fmt, ts)` | Truncate to year/month/day/hour |

Format strings use the Java `SimpleDateFormat` syntax: `yyyy-MM-dd`, `MMddHHmm`, `HH:mm:ss`, etc.

## Code Examples

```python
# Regular Python UDF
from pyspark.sql.types import LongType

def cubed(s):
    return s * s * s

spark.udf.register("cubed", cubed, LongType())
spark.sql("SELECT id, cubed(id) AS id_cubed FROM udf_test").show()
```

```python
# Pandas UDF (vectorized — much faster than regular PySpark UDF)
import pandas as pd
from pyspark.sql.functions import pandas_udf, col
from pyspark.sql.types import LongType

@pandas_udf(LongType())
def cubed(a: pd.Series) -> pd.Series:
    return a * a * a

df.select("id", cubed(col("id"))).show()
```

```python
# JDBC read with partitioning
jdbc_df = (spark.read.format("jdbc")
           .option("url", "jdbc:postgresql://host/db")
           .option("dbtable", "schema.table")
           .option("user", "u").option("password", "p")
           .option("numPartitions", 10)
           .option("partitionColumn", "id")
           .option("lowerBound", 1000)
           .option("upperBound", 10000)
           .load())

# JDBC write
(df.write.format("jdbc")
   .option("url", "jdbc:postgresql://host/db")
   .option("dbtable", "schema.table")
   .option("user", "u").option("password", "p")
   .save())
```

```python
# Joins — default inner
joined = foo.join(airports, airports.IATA == foo.origin)

# Broadcast hint
from pyspark.sql.functions import broadcast
joined = foo.join(broadcast(airports), "IATA")
```

```python
# Window function — dense_rank top-3 per group
spark.sql("""
SELECT origin, destination, TotalDelays, rank
FROM (
  SELECT origin, destination, TotalDelays,
         dense_rank() OVER (PARTITION BY origin ORDER BY TotalDelays DESC) as rank
  FROM departureDelaysWindow
) t
WHERE rank <= 3
""").show()
```

```python
# Modifications (exam loves these)
from pyspark.sql.functions import expr

foo2 = foo.withColumn("status",
                      expr("CASE WHEN delay <= 10 THEN 'On-time' ELSE 'Delayed' END"))
foo3 = foo2.drop("delay")
foo4 = foo3.withColumnRenamed("status", "flight_status")
```

```python
# Pivot
(df.groupBy("destination")
   .pivot("month", [1, 2])
   .agg({"delay": "avg"}))
```

```python
# Date/time functions (exam Sec 3.4)
from pyspark.sql.functions import (
    to_date, to_timestamp, date_format,
    unix_timestamp, from_unixtime,
    year, month, dayofmonth, hour, minute, second,
    date_add, datediff, months_between, current_date,
)

# Damji's airport-delays example: column 'date' is "MMddHHmm" e.g. "02190925"
flights2 = (flights
    .withColumn("ts",        to_timestamp("date", "MMddHHmm"))
    .withColumn("day_of_yr", dayofyear("ts"))
    .withColumn("hr",        hour("ts"))
    .withColumn("date_str",  date_format("ts", "yyyy-MM-dd HH:mm")))

# String → Unix epoch (seconds, long) → back to string
df.withColumn("epoch",      unix_timestamp("date_str", "yyyy-MM-dd HH:mm:ss"))
df.withColumn("readable",   from_unixtime(col("epoch"), "yyyy-MM-dd"))

# Extract components from a TimestampType
df.select(year("ts"), month("ts"), dayofmonth("ts"), hour("ts")).show()

# Arithmetic
df.withColumn("plus_7d",    date_add("ts", 7))
df.withColumn("days_since", datediff(current_date(), "ts"))
df.withColumn("months_ago", months_between(current_date(), "ts"))
```

## Mental Models

- **"UDF = opaque box for Catalyst"** → it can't optimize across the boundary. Use built-in functions when possible.
- **"Pandas UDF = batched UDF"** → Arrow + Pandas Series = no per-row pickle.
- **"JDBC without partitioning = single-connection bottleneck"** → always set `numPartitions` + bounds for large reads.
- **"Default join is inner"** → exam may show a join without type and expect you to know.

## Anti-patterns

- **Using a regular Python UDF when a built-in exists**: kills Catalyst optimization and slow due to JVM↔Python serialization.
- **JDBC bulk read with no partitioning options**: 1 driver connection, hours of waiting, source DB saturation.
- **Choosing a `partitionColumn` with skew** (e.g., one value dominates): one task does all work.
- **Relying on subexpression evaluation order in SQL** (`WHERE s IS NOT NULL AND strlen(s) > 1`): not guaranteed → null-check **inside** the UDF or use `CASE WHEN`.
- **Unbounded window definitions**: each window grouping must fit in one executor → OOM risk.
- **Wrong date format string**: `to_date("2024-01-31", "yyyy/MM/dd")` returns `null` silently. Spark 3.0+ uses `DateTimeFormatter` semantics — stricter than 2.x. Set `spark.sql.legacy.timeParserPolicy=LEGACY` only if you need 2.x leniency.
- **Forgetting to cast string → date before extraction**: `year("2024-01-31")` on a `StringType` column fails. Cast with `to_date()` first.

## Key Takeaways

1. UDFs are **per-session** and **opaque to Catalyst** — prefer built-ins.
2. **Pandas UDFs** (`@pandas_udf`) use Arrow for vectorized execution — fast Python UDFs.
3. JDBC partitioning: `numPartitions` + `partitionColumn` + `lowerBound`/`upperBound`.
4. Default join is **inner**; full set: `inner, cross, outer, full, full_outer, left, left_outer, right, right_outer, left_semi, left_anti`.
5. DataFrame modification idioms: `withColumn`, `drop`, `withColumnRenamed`.
6. Window functions need `OVER (PARTITION BY … ORDER BY …)` and each window must fit in an executor.
7. **Date/time** (Sec 3.4): `to_date`/`to_timestamp` to parse, `date_format` to render, `unix_timestamp`/`from_unixtime` for epoch conversion, `year`/`month`/`dayofmonth`/`hour`/`minute`/`second` to extract components. Format strings use Java `SimpleDateFormat`.

## Connects To
- **Ch 7**: Broadcast joins, join strategies, AQE, shared variables (broadcast vars + accumulators)
- **Ch 12**: Pandas UDFs redesigned with type hints in Spark 3.0
- **Exam Sec 2 + Sec 3**: UDFs, joins (inner/left/broadcast/cross/union), window operations, withColumn/drop/withColumnRenamed, **date/time functions (Sec 3.4)**
