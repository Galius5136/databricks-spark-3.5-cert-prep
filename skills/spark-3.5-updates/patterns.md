# Patterns — Spark 3.1 → 3.5 Updates

> Patterns covering the three skill topics: Pandas UDF/Arrow, new built-in functions, AQE delta.

## Migrate a legacy `PandasUDFType` UDF to type hints

**When**: You're updating a codebase from Spark 3.0-era (Damji book) PandasUDF syntax to current.
**How**:
```python
# Before (legacy, deprecated since 3.0)
from pyspark.sql.functions import pandas_udf, PandasUDFType

@pandas_udf("long", PandasUDFType.SCALAR)
def cubed(s):
    return s * s * s

# After (modern, Spark 3.0+)
import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("long")
def cubed(s: pd.Series) -> pd.Series:
    return s * s * s
```
**Trade-offs**: One-line type-hint change. The legacy form still works but emits deprecation warnings and will be removed eventually.

---

## Choose between `@udf(useArrow=True)` and `@pandas_udf`

**When**: You need a custom Python UDF and want it fast.
**How** — decision tree:
- Logic is naturally **row-by-row** (e.g., `len(s)`, regex on one string) → `@udf(returnType=..., useArrow=True)` (Spark 3.5+)
- Logic can be **vectorized over a Series** (e.g., `s * 2`, `s.str.upper()`) → `@pandas_udf` (any of the 4 type-hint shapes)
- You need to operate on **whole DataFrame batches** (filter/expand rows) → `mapInPandas(func, schema)` (Pandas Function API)
- You need **per-group custom logic** → `groupby().applyInPandas(func, schema)`
- You need a **join-like** operation between two DataFrames cogrouped by key → `groupby().cogroup(other).applyInPandas(func, schema)`

---

## Initialize once per worker (Iterator Pandas UDF)

**When**: Loading a model or building a lookup table that's expensive to construct.
**How**:
```python
from typing import Iterator
import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("double")
def score(it: Iterator[pd.Series]) -> Iterator[pd.Series]:
    model = expensive_load_model()       # once per Python worker
    for batch in it:
        yield pd.Series(model.predict(batch.tolist()))
```
**Trade-offs**: Model loaded once per Python worker process (not per batch). Critical for large models.

---

## Grouped custom transformation with `applyInPandas`

**When**: Per-group logic that doesn't fit any built-in aggregation.
**How**:
```python
import pandas as pd

def normalize(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf["v"] = (pdf["v"] - pdf["v"].mean()) / pdf["v"].std()
    return pdf

df.groupby("group_key").applyInPandas(normalize, schema="group_key string, v double").show()
```
**Trade-offs**: Each group must fit in executor memory. Heavily skewed keys → OOM risk.

---

## Filter batches with `mapInPandas`

**When**: Per-batch filtering or expansion logic.
**How**:
```python
from typing import Iterable
import pandas as pd

def filter_batches(it: Iterable[pd.DataFrame]) -> Iterable[pd.DataFrame]:
    for pdf in it:
        yield pdf[pdf.age > 18]

df.mapInPandas(filter_batches, schema=df.schema).show()
```
**Trade-offs**: Output length is unconstrained (unlike Series-to-Series Pandas UDFs).

---

## Replace ad-hoc array logic with `array_append` / `array_compact` / `array_insert` (3.4+)

**When**: Before 3.4 you'd write `F.concat(col, F.array(F.lit(x)))` or `F.filter(col, lambda x: x.isNotNull())`. Now there are direct functions.
**How**:
```python
from pyspark.sql import functions as F

# Append (3.4+)
df.withColumn("arr2", F.array_append("arr", F.lit("x")))

# Remove nulls (3.4+, refined 3.5)
df.withColumn("arr_clean", F.array_compact("arr"))

# Insert at position (3.4+; 3.5 validates non-zero index)
df.withColumn("arr3", F.array_insert("arr", F.lit(2), F.lit("new")))

# Prepend (3.5+)
df.withColumn("arr4", F.array_prepend("arr", F.lit("first")))
```
**Trade-offs**: Cleaner code; works only on Spark 3.4+ (3.5 for `array_prepend`).

---

## Use `median` / `mode` / `any_value` (3.4+) as standalone aggregates

**When**: Before 3.4, computing median required `percentile_approx`; mode required a `groupBy → count → orderBy → first` chain.
**How**:
```python
from pyspark.sql import functions as F

df.groupBy("k").agg(
    F.median("v").alias("med"),
    F.mode("category").alias("most_common"),
    F.any_value("region").alias("any_region"),  # any non-null
).show()
```
**Trade-offs**: Cleaner, exact (not approximate) for `median` (3.4+).

---

## Test DataFrame equality with `assertDataFrameEqual` (3.5)

**When**: Writing unit tests for PySpark code.
**How**:
```python
from pyspark.testing.utils import assertDataFrameEqual

expected = spark.createDataFrame([(1, "a"), (2, "b")], "id int, name string")
actual = my_transformation(input_df)
assertDataFrameEqual(actual, expected)
```
**Trade-offs**: New in Spark 3.5. Before 3.5 you had to compare `.collect()` outputs or write your own helper.

---

## AQE config sanity check (3.2+)

**When**: Upgrading from Spark 3.0/3.1 to 3.2+; verifying AQE behavior on existing workloads.
**How**:
```python
# Confirm AQE is on (default since 3.2)
spark.conf.get("spark.sql.adaptive.enabled")  # 'true'

# Inspect partition coalesce behavior
print(spark.conf.get("spark.sql.adaptive.coalescePartitions.parallelismFirst"))
# default 'true' — IGNORES advisoryPartitionSizeInBytes; partition size is best-effort

# To actually respect target partition size:
spark.conf.set("spark.sql.adaptive.coalescePartitions.parallelismFirst", "false")
```
**Trade-offs**: `parallelismFirst=true` is a common gotcha — users expect `advisoryPartitionSizeInBytes` to drive partition size but it's silently ignored.

---

## Force skew optimization even with extra shuffle (3.3)

**When**: You know the workload has skew and want AQE to handle it even at the cost of an extra shuffle.
**How**:
```python
spark.conf.set("spark.sql.adaptive.forceOptimizeSkewedJoin", "true")
```
**Trade-offs**: Use only when you've confirmed skew is the bottleneck. The extra shuffle isn't free.

---

## Enable SMJ → ShuffledHashJoin runtime conversion (3.2)

**When**: You have many medium-sized joins where the runtime size is small enough to skip the sort but too big for BHJ.
**How**:
```python
# Set per-partition local map threshold (default 0 = disabled)
spark.conf.set("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold", "67108864")  # 64 MB
```
**Trade-offs**: If all post-shuffle partitions fit ≤ this threshold, AQE switches to SHJ instead of SMJ, avoiding the sort. Setting too high → OOM in workers building local hash maps.

---

## Anti-patterns

- **Using `PandasUDFType.*` in new code** — deprecated since 3.0; use type hints.
- **Bounded window with grouped-aggregate Pandas UDF** — only unbounded windows are supported.
- **Calling `groupby().applyInPandas` on skewed keys** — each group must fit in memory; one massive group will OOM.
- **Assuming `useArrow=True` vectorizes** — it doesn't; it's still row-by-row. Use `@pandas_udf` for true vectorization.
- **Trusting `advisoryPartitionSizeInBytes` while `parallelismFirst=true`** (3.2 default) — the advisory size is silently ignored.
- **Memorizing post-3.5 features for the exam** — anything Spark 4.x labeled is out of scope.
