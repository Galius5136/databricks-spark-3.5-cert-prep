# Chapter 1: Pandas UDF & Arrow APIs (Spark 3.0 → 3.5)

> **Scope**: Sec 7 obj 2 "Create and invoke Pandas UDF". Self-contained: assume the reader doesn't know Pandas UDF.
>
> **Delta note**: The Damji book (ch. 5) shows the **legacy** `PandasUDFType` syntax (`@pandas_udf("long", PandasUDFType.SCALAR)`). **From Spark 3.0+ this is deprecated** — modern code uses **Python type hints** to express the same intent. This chapter covers the current 3.5 approach end-to-end.

## Core Idea
A **Pandas UDF** is a vectorized Python UDF that uses **Apache Arrow** to transfer data between the JVM and Python in columnar batches, then operates on **pandas Series / DataFrame** inside Python. Vastly faster than the default row-by-row pickled Python UDF. Spark 3.0+ uses Python **type hints** to determine the UDF shape (Series→Series, iterator, grouped aggregate, …); the legacy `functionType=PandasUDFType.*` parameter is deprecated.

Spark 3.5 also introduced a **third UDF kind**: the **Arrow Python UDF** (`@udf(returnType=..., useArrow=True)`) — a row-by-row UDF that uses Arrow only for the data transport, sitting between classic Python UDFs and full Pandas UDFs.

## API surfaces at a glance

| API | Operates on | When to use |
|---|---|---|
| `@udf` (default, pickled) | row-by-row Python objects | Simple custom logic; small data |
| `@udf(useArrow=True)` (3.5+) | row-by-row, Arrow transport | Same use case but with better type coercion |
| `@pandas_udf` | batches as pd.Series / pd.DataFrame | Heavy numeric work, vectorized ops |
| `DataFrame.mapInPandas(func, schema)` | iterator of pd.DataFrame batches | Whole-DataFrame batch transformations |
| `GroupedData.applyInPandas(func, schema)` | one pd.DataFrame per group | Custom per-group transformations |
| `groupby().cogroup(other).applyInPandas(func, schema)` | two pd.DataFrames per cogroup key | Custom join-like operations |

## Setup & versions

### Versions

| Package | Min version |
|---|---|
| Apache Spark | 3.0 (type hints), 3.5 (Arrow Python UDFs) |
| PyArrow | **4.0.0** |
| pandas | **1.0.5** |

### Enable Arrow for `toPandas` / `createDataFrame` (optional but recommended)
```python
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
```

### Memory savings on big `toPandas` (Spark 3.2+)
```python
spark.conf.set("spark.sql.execution.arrow.pyspark.selfDestruct.enabled", "true")
```
Experimental — may yield read-only arrays on subsequent ops. Workaround: copy affected cols.

### Tune Arrow batch size
```python
spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "5000")  # default 10000
```

## Pandas UDF — 4 type-hint variants (memorize for the exam)

### 1. Series → Series (scalar / element-wise)

Type hint: `pd.Series, ... -> pd.Series`. Output length **must equal** input length.

```python
import pandas as pd
from pyspark.sql.functions import col, pandas_udf
from pyspark.sql.types import LongType

@pandas_udf(LongType())
def multiply(a: pd.Series, b: pd.Series) -> pd.Series:
    return a * b

df.select(multiply(col("x"), col("x"))).show()
```

### 2. Iterator of Series → Iterator of Series

Type hint: `Iterator[pd.Series] -> Iterator[pd.Series]`. **Use case**: expensive per-worker initialization done once, then applied to all batches.

```python
from typing import Iterator

@pandas_udf("long")
def with_state(iterator: Iterator[pd.Series]) -> Iterator[pd.Series]:
    state = expensive_setup()        # once per Python worker
    for batch in iterator:
        yield process(batch, state)
```

### 3. Iterator of Tuple of Series → Iterator of Series

Type hint: `Iterator[Tuple[pd.Series, ...]] -> Iterator[pd.Series]`. Multi-column variant of #2.

```python
from typing import Iterator, Tuple

@pandas_udf("long")
def mul(it: Iterator[Tuple[pd.Series, pd.Series]]) -> Iterator[pd.Series]:
    for a, b in it:
        yield a * b
```

### 4. Series → Scalar (grouped aggregate / window)

Type hint: `pd.Series, ... -> Any` (primitive or `numpy.float64` etc.).

```python
@pandas_udf("double")
def mean_udf(v: pd.Series) -> float:
    return v.mean()

df.groupby("id").agg(mean_udf("v")).show()

# Window
from pyspark.sql import Window
w = Window.partitionBy("id").rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
df.withColumn("mean_v", mean_udf("v").over(w)).show()
```

**Limitations**: no partial aggregation (loads all group data into memory); **only unbounded windows**; return must be primitive / numpy.

### Struct columns
When input/output is `StructType`, the type hint uses `pd.DataFrame` instead of `pd.Series`:
```python
@pandas_udf("col1 string, col2 long")
def f(s1: pd.Series, s2: pd.Series, s3: pd.DataFrame) -> pd.DataFrame:
    s3["col2"] = s1 + s2.str.len()
    return s3
```

## Pandas Function APIs (3 forms)

Different from Pandas UDFs: these operate on **whole DataFrames** (not single columns) and the return schema is given via the **`schema`** parameter, not type hints.

### `DataFrame.mapInPandas(func, schema)`
Map an iterator of `pd.DataFrame` batches → iterator of `pd.DataFrame`. Output length is **free** (can filter, expand).
```python
from typing import Iterable

def keep_only_id_1(it: Iterable[pd.DataFrame]) -> Iterable[pd.DataFrame]:
    for pdf in it:
        yield pdf[pdf.id == 1]

df.mapInPandas(keep_only_id_1, schema=df.schema).show()
```

### `GroupedData.applyInPandas(func, schema)`
Split-apply-combine. Each group is loaded into memory as a `pd.DataFrame`.
```python
def subtract_mean(pdf: pd.DataFrame) -> pd.DataFrame:
    return pdf.assign(v=pdf.v - pdf.v.mean())

df.groupby("id").applyInPandas(subtract_mean, schema="id long, v double").show()
```
⚠️ All group data must fit in executor memory. `maxRecordsPerBatch` does NOT apply here.

### `groupby().cogroup(other).applyInPandas(func, schema)`
Join-like co-grouping by a shared key.
```python
def merged(left: pd.DataFrame, right: pd.DataFrame) -> pd.DataFrame:
    return pd.merge_ordered(left, right)

df1.groupby("id").cogroup(df2.groupby("id")).applyInPandas(
    merged, schema="time int, id int, v1 double, v2 string"
).show()
```
⚠️ Requires full shuffle; both sides of each cogroup loaded in memory.

## Arrow Python UDF (Spark 3.5+)

A **row-by-row** Python UDF that uses Arrow only for **transport** (not for vectorized ops on batches). Sits between default pickled UDFs and Pandas UDFs.

```python
from pyspark.sql.functions import udf

@udf(returnType="int")                 # default, pickled
def slen(s): return len(s)

@udf(returnType="int", useArrow=True)  # Arrow transport, still row-at-a-time
def arrow_slen(s): return len(s)
```

### Global enable (when `useArrow` is left as `None`)
```python
spark.conf.set("spark.sql.execution.pythonUDF.arrow.enabled", "true")
```
The config takes effect **only** when `useArrow` is `None` (the default). Explicit `True`/`False` always wins.

### When to prefer over default pickled UDF
- Same expressivity as classic `@udf`
- **Better type coercion** — handles dates, datetimes, tuples consistently; no silent `None` fallback for type mismatches
- Faster transport (Arrow batched serialization)

### When to prefer Pandas UDF instead
- When you can rewrite the logic to operate on a batch (`pd.Series` → `pd.Series`) → much faster than row-by-row, even with Arrow.

## Delta vs the Damji book (ch.5)

The book (Spark 3.0 era) shows:
```python
# Legacy syntax — DEPRECATED but still works
from pyspark.sql.functions import pandas_udf, PandasUDFType

@pandas_udf("long", PandasUDFType.SCALAR)
def cubed(s):
    return s * s * s
```

In Spark 3.0+, the same thing is expressed with **type hints**:
```python
@pandas_udf("long")
def cubed(s: pd.Series) -> pd.Series:
    return s * s * s
```

| Legacy `PandasUDFType` | Modern type hint |
|---|---|
| `SCALAR` | `pd.Series → pd.Series` |
| `SCALAR_ITER` | `Iterator[pd.Series] → Iterator[pd.Series]` |
| `GROUPED_AGG` | `pd.Series → Any` (scalar) |
| `GROUPED_MAP` | `pd.DataFrame → pd.DataFrame` (use `applyInPandas`, not `@pandas_udf`) |

`GROUPED_MAP` in the book is now expressed as `groupby().applyInPandas(...)` — a Pandas Function API, not a `@pandas_udf`.

## Anti-patterns

- **Using `PandasUDFType.*` in new code** — works but deprecated; type hints are the standard.
- **`@pandas_udf` for `GROUPED_MAP`-style ops** — use `applyInPandas` instead (cleaner; the `@pandas_udf(GROUPED_MAP)` path is the legacy way).
- **Calling a Pandas UDF on huge groups without partitioning awareness** — group data must fit in memory.
- **Bounded window with grouped-aggregate Pandas UDF** — only **unbounded** windows are supported.
- **Forgetting Arrow Python UDF is still row-by-row** — `useArrow=True` doesn't vectorize the loop; it just speeds up transport and improves type coercion. For true vectorization, use `@pandas_udf`.

## Exam-ready checklist (Sec 7 obj 2)

- [ ] Know the 4 Pandas UDF type-hint shapes (Series→Series / Iterator / Iterator-of-Tuples / Series→Scalar)
- [ ] Recognize the legacy `PandasUDFType` syntax (from Damji book) and its mapping to type hints
- [ ] Know how to call `groupby().applyInPandas(func, schema)`, `mapInPandas`, and `cogroup().applyInPandas`
- [ ] Know the difference between Arrow Python UDF (`useArrow=True`, row-by-row) and Pandas UDF (vectorized, batch)
- [ ] Know required versions: PyArrow ≥4.0.0, pandas ≥1.0.5
- [ ] Know that bounded windows + grouped-aggregate Pandas UDF = not supported
- [ ] Know that all group data must fit in memory for `applyInPandas`

## Sources used
- https://spark.apache.org/docs/3.5.7/api/python/user_guide/sql/arrow_pandas.html (primary)
- https://spark.apache.org/docs/3.5.7/api/python/reference/pyspark.sql/api/pyspark.sql.functions.pandas_udf.html (API ref)
- https://spark.apache.org/docs/3.5.7/api/python/reference/pyspark.sql/api/pyspark.sql.functions.udf.html (`useArrow` parameter)

All content above is synthesized from the URLs in the Sources list — fetch them directly to regenerate.
