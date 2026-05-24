# Patterns — Pandas API on Spark Techniques

> Spark 3.5.7. Scope: `pyspark.pandas` only. Pandas UDF / Spark Connect references are cross-links, not patterns.

## Migrate an existing pandas script to scale

**When**: An existing pandas script hits memory limits on the data you want to process.
**How**:
```python
# Before
import pandas as pd
df = pd.read_csv("huge.csv")
result = df.groupby("country").agg({"revenue": "sum"})

# After — one import change
import pyspark.pandas as pd
df = pd.read_csv("huge.csv")
result = df.groupby("country").agg({"revenue": "sum"})
```
**Trade-offs**: Works for most pandas operations (~83%+ coverage at the time of merger). Watch for: (a) Python built-ins / for-loops that assume local iteration (`for x in series:` won't work), (b) operations between two different DataFrames raise unless you opt in via `compute.ops_on_diff_frames=True`.

---

## Configure Spark before importing `pyspark.pandas`

**When**: You need custom executor memory, Arrow, or other Spark config.
**How**:
```python
from pyspark.sql import SparkSession

(SparkSession.builder
   .appName("pandas-on-spark")
   .config("spark.executor.memory", "4g")
   .config("spark.sql.execution.arrow.pyspark.enabled", "true")
   .getOrCreate())

import pyspark.pandas as ps  # picks up the session automatically
```
**Trade-offs**: Must happen *before* `import pyspark.pandas`. Once a session exists, `pyspark.pandas` uses it.

---

## Round-trip to PySpark for a Spark-only operation

**When**: You need a PySpark operation not in pandas-on-Spark (e.g., a Spark-specific function), then continue in pandas style.
**How**:
```python
import pyspark.pandas as ps
from pyspark.sql.functions import broadcast

psdf = ps.DataFrame({'id': range(10), 'k': ['x'] * 10})

# Drop into PySpark — preserve index as a column
sdf = psdf.to_spark(index_col='__pdx__')

# Do something PySpark-specific
sdf2 = sdf.join(broadcast(other_sdf), "k")

# Back to pandas style, no default-index overhead
psdf2 = sdf2.pandas_api(index_col='__pdx__')
```
**Trade-offs**: Without `index_col`, you pay the default-index regeneration cost on the way back.

---

## Pick the right default index type

**When**: Setting up a new pandas-on-Spark workload.
**How**:
```python
import pyspark.pandas as ps

# Small data, sequential index needed:
ps.set_option('compute.default_index_type', 'sequence')

# Default for production large data (3.5 default):
ps.set_option('compute.default_index_type', 'distributed-sequence')

# Maximum performance, don't care about index values:
ps.set_option('compute.default_index_type', 'distributed')
```
**Trade-offs**:
- `sequence` collapses to one partition → bad on big data.
- `distributed-sequence` distributes but adds a zip-with-index pass → middle ground.
- `distributed` is fastest but indices are non-sequential. **Never combine with `ops_on_diff_frames=True`**.

---

## Inspect the plan before running

**When**: Performance is mysterious or a query takes longer than expected.
**How**:
```python
psdf = ps.DataFrame({'id': range(10**7)})
psdf = psdf[psdf.id > 5_000_000].sort_values("id")
psdf.spark.explain()      # short
psdf.spark.explain(True)  # extended (parsed/analyzed/optimized/physical)
```
**What to look for**:
- `Exchange` → shuffle (expensive)
- `Exchange SinglePartition` → all data on one node (very bad on large data)
- `BroadcastHashJoin` → good for small-side joins

---

## Truncate a long lineage with a checkpoint

**When**: After many chained operations, Spark's plan optimization slows down or `explain()` looks monstrous.
**How**:
```python
psdf = ps.read_csv("big.csv")
psdf = psdf[psdf.year > 2020]
psdf['ratio'] = psdf['a'] / psdf['b']
psdf = psdf.groupby('country').head(100)

# Stop the lineage build-up
psdf = psdf.spark.local_checkpoint()   # in executor memory (cheap)
# Or persist to fs:
# psdf = psdf.spark.checkpoint()
```
**Trade-offs**: `local_checkpoint()` is faster, fits in executor memory; `checkpoint()` requires `sparkContext.setCheckpointDir(...)` and writes to disk.

---

## Use the pandas-on-Spark method, not the Python built-in

**When**: You're tempted to write `max(my_series)` or `for x in my_series:`.
**How**:
```python
import pyspark.pandas as ps

s = ps.Series([1, 2, 3])

# ❌ Doesn't work — pandas-on-Spark deliberately doesn't implement __iter__
# max(s)
# sum(s)
# for v in s: ...

# ✅ Use the method
s.max()    # 3
s.sum()    # 6
s.apply(lambda v: v * 2)
```
**Trade-offs**: Built-ins on a pandas Series collect to the driver silently. Pandas-on-Spark refuses to enable that silent OOM trap.

---

## Replace a `for` loop with `.apply()` (with type hint)

**When**: Translating a pandas script that loops over a Series.
**How**:
```python
import pyspark.pandas as ps
import numpy as np

psser = ps.Series([20., 21., 12.])

def square(t) -> np.float64:   # return type hint REQUIRED
    return t * t

psser.apply(square)
```
**Trade-offs**: pandas-on-Spark needs the return type hint to build the Spark plan. Skipping it causes runtime errors.

---

## Use `option_context` for scoped changes

**When**: You want to temporarily change behavior in a code block.
**How**:
```python
import pyspark.pandas as ps

with ps.option_context("compute.max_rows", 5_000_000, "display.max_rows", 50):
    # Inside this block, behavior is changed
    big_psdf.head(50).to_pandas()

# Outside the block, defaults are restored automatically
```
**Trade-offs**: Cleaner than manual set/reset — guaranteed reset on exit even if an exception fires.

---

## Anti-patterns to avoid

- **Blindly enabling `compute.ops_on_diff_frames=True`**: it's False by default for a reason (expensive implicit join). Restructure your query before flipping the flag.
- **Calling `.to_pandas()` on multi-GB data**: OOMs the driver. Filter / sample first.
- **`distributed` index + `ops_on_diff_frames=True`**: indices are indeterministic → join alignment is broken → wrong results.
- **Duplicate column names or case-conflict (`a` and `A`)**: Spark SQL rejects. Either rename or set `spark.sql.caseSensitive=true` (carefully).
- **Reserved column names** (`__foo__` pattern): used internally; behavior undefined.
- **`DataFrame.rank()` on large data**: forces single-partition. Use `GroupBy.rank()`.
- **Implicit sort just for display**: `sort_values()` triggers a shuffle. Sort only when you need the order.

## Cross-references (don't expand)

- **Pandas UDF (`@pandas_udf`)** — Different API, separate skill.
- **Spark Connect** — Orthogonal client-server transport. See skill `spark-connect`.
