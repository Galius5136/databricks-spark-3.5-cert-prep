# Chapter 1: Pandas API on Spark (`pyspark.pandas`)

> **Version scope**: Spark 3.5.7 official docs. Pandas API on Spark was introduced in **Spark 3.2** (Koalas merger). All content here is **in-scope** for the Databricks Associate exam Sec 7. Spark 4.x specifics, if any, are flagged ⚠️.
>
> **Out of scope for this chapter**: Pandas UDF (`@pandas_udf`) — different topic, will be covered in a separate skill. Spark Connect — see skill `spark-connect`.

## Core Idea
**Pandas API on Spark** (importable as `import pyspark.pandas as ps`) is a **drop-in pandas-compatible API that runs distributed on Spark**. It started as the standalone **Koalas** project and was merged into PySpark with **Spark 3.2** (SPIP under Project Zen). Goal: let pandas users scale to multi-TB datasets with **minimal code changes** — just swap `import pandas as pd` for `import pyspark.pandas as ps`.

It sits as a **third API surface** alongside pandas and PySpark DataFrame, with explicit conversions between all three.

## Three DataFrames, one mental model

| API | Where it runs | When to use |
|---|---|---|
| **pandas DataFrame** | Single machine, all in RAM | Small datasets that fit in memory |
| **Pandas API on Spark** (`pyspark.pandas`) | Distributed on Spark | Large datasets, *keep pandas syntax* |
| **PySpark DataFrame** | Distributed on Spark | Low-level Spark control, SQL integration |

## Advantages (exam objective 1: "Explain advantages of using Pandas API on Spark")

1. **Familiar pandas syntax at Spark scale** — code that worked on a 60 GB single-machine pandas job runs on a 15 TB cluster job with just an import change.
2. **No extra install** since Spark 3.2 — `pyspark.pandas` ships with PySpark; no separate `pip install koalas` anymore.
3. **Single-machine speedup via Catalyst** — even without a cluster, the Spark SQL Catalyst optimizer + whole-stage codegen can outperform native pandas on joins/aggregations (Databricks 2021 benchmark: ~4× faster join on 130 GB CSV; pandas OOMed on chained ops that pandas-on-Spark completed in 4.5s).
4. **Unified analytics** — same DataFrame can feed `pyspark.pandas.sql(...)`, Spark Structured Streaming, and MLlib.
5. **Lazy execution** — operations don't trigger Spark jobs until needed; query planning amortizes complex pipelines.
6. **All Spark features work** — history server, web UI, deployment modes, dynamic allocation, AQE.

## Getting started

```python
import pyspark.pandas as ps        # canonical import (note the alias `ps`)

# Construction
psdf = ps.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
psdf = ps.range(10)                # equivalent of pd.RangeIndex DataFrame
psdf = ps.read_csv("path/to/large.csv")
```

The returned object **behaves like a pandas DataFrame** — `.head()`, `.groupby()`, `.merge()`, `.plot()`, slicing, boolean masks — but every operation builds a Spark execution plan under the hood.

## Conversions between the three APIs

| Conversion | Method |
|---|---|
| pandas-on-Spark → pandas | `psdf.to_pandas()` |
| pandas → pandas-on-Spark | `ps.from_pandas(pdf)` |
| pandas-on-Spark → PySpark | `psdf.to_spark()` |
| PySpark → pandas-on-Spark | `sdf.pandas_api()` |

### Examples

```python
import pyspark.pandas as ps

# pandas-on-Spark → pandas (⚠️ collects to driver)
psdf = ps.range(10)
pdf = psdf.to_pandas()

# pandas → pandas-on-Spark
psdf = ps.from_pandas(pdf)

# pandas-on-Spark → PySpark
sdf = psdf.to_spark().filter("id > 5")

# PySpark → pandas-on-Spark
psdf = sdf.pandas_api()
```

### Preserving the index across Spark roundtrip

PySpark DataFrames have **no index column**. A naive `to_spark()` → `.pandas_api()` roundtrip generates a new default index (overhead). Pass `index_col` to preserve it:

```python
psdf = ps.DataFrame({'id': range(10)}, index=range(10))
sdf  = psdf.to_spark(index_col='index')      # carry the index as a column
sdf  = sdf.filter("id > 5")
psdf = sdf.pandas_api(index_col='index')     # restore the index — no default-index overhead
```

## Options & settings

`pyspark.pandas` has its own options system. Four ways to interact:

```python
import pyspark.pandas as ps

ps.options.display.max_rows          # attribute access
ps.get_option("display.max_rows")    # function
ps.set_option("display.max_rows", 101)
ps.reset_option("display.max_rows")

# Scoped change
with ps.option_context("display.max_rows", 10, "compute.max_rows", 5):
    ...
```

### Options you should know (Spark 3.5 defaults)

| Option | Default | What it controls |
|---|---|---|
| `display.max_rows` | 1000 | Rows in repr/output |
| `compute.max_rows` | 1000 | Threshold for shortcut (collect → pandas) vs Spark execution |
| `compute.shortcut_limit` | 1000 | Rows used to infer schema before deciding shortcut |
| `compute.ops_on_diff_frames` | **False** | If False, operations between two distinct DataFrames raise (forces you to opt in to the implicit join cost) |
| `compute.default_index_type` | **`'distributed-sequence'`** | Default index strategy |
| `compute.default_index_cache` | `'MEMORY_AND_DISK_SER'` | Storage level for distributed-sequence indexing |
| `compute.ordered_head` | False | Apply natural ordering before `head()` (slower but deterministic) |
| `compute.eager_check` | True | Pre-validate (extra Spark jobs but earlier errors) |
| `compute.isin_limit` | 80 | Above this, `Column.isin(list)` switches to broadcast join |
| `plotting.backend` | `'plotly'` | `'plotly'` (interactive) or `'matplotlib'` (static) |

### The three index types (exam-worthy)

`compute.default_index_type` accepts:

| Value | Distribution | Sequence guarantee | Performance | Use case |
|---|---|---|---|---|
| `'sequence'` | **Single partition** | yes | poor on large data | small datasets only |
| **`'distributed-sequence'`** (default) | distributed | yes (globally sequential) | medium | production default |
| `'distributed'` | distributed | **no** (indeterministic IDs) | best | when index values don't matter |

⚠️ **Trap**: combining `compute.default_index_type='distributed'` with `compute.ops_on_diff_frames=True` produces **unpredictable** results — the join uses indeterministic indices.

## Best practices (exam-relevant)

### Configure Spark BEFORE importing `pyspark.pandas`
```python
from pyspark import SparkConf, SparkContext
conf = SparkConf().set('spark.executor.memory', '2g')
SparkContext(conf=conf)

import pyspark.pandas as ps   # picks up the existing context automatically
```

### Enable Arrow optimization
```python
from pyspark.sql import SparkSession
(SparkSession.builder
   .appName("pandas-on-spark")
   .config("spark.sql.execution.arrow.pyspark.enabled", "true")
   .getOrCreate())

import pyspark.pandas as ps
```

### Inspect the physical plan
```python
psdf = ps.DataFrame({'id': range(10)})
psdf = psdf[psdf.id > 5]
psdf.spark.explain()        # see the underlying Spark plan
```

### Checkpoint to truncate long lineages
After chained ops, the Spark plan can grow huge:
```python
psdf = psdf.spark.local_checkpoint()   # in-memory; cheap, no fs write
# or
psdf = psdf.spark.checkpoint()         # writes to checkpoint dir
```

### Use `GroupBy.rank()` instead of `DataFrame.rank()`
`DataFrame.rank()` forces an `Exchange SinglePartition` — all data lands on one node. `GroupBy.rank()` distributes by key.

### Use pandas-on-Spark methods, NOT Python built-ins
`pyspark.pandas` deliberately doesn't implement `__iter__` to prevent silent driver-side collection:

```python
# ❌ pandas works; pandas-on-Spark fails
max(ps.Series([1, 2, 3]))

# ✅ Use the method
ps.Series([1, 2, 3]).max()
```

Same for `min`, `sum`, list comprehensions, `for` loops over a Series.

### Use `.apply()` instead of for-loops
```python
import numpy as np
psser = ps.Series([20., 21., 12.])

def square(t) -> np.float64:
    return t ** 2

psser.apply(square)
```

## Anti-patterns

- **`.to_pandas()` on a multi-GB DataFrame** — collects everything to the driver → OOM.
- **`for x in ps_series:`** — fails (no `__iter__`); use `.apply()`, vectorized ops, or `.to_pandas()` then iterate (only if small).
- **Duplicate or case-different column names** — Spark SQL rejects them. `psdf.columns = ["a","a"]` errors; same for `'a'` and `'A'` unless `spark.sql.caseSensitive=true`.
- **Reserved column names** with leading + trailing `__` (e.g., `__index_level_0__`) — used internally; behavior undefined if you use them.
- **Combining `default_index_type='distributed'` with `ops_on_diff_frames=True`** — indeterministic alignment.
- **Operations on different DataFrames** (e.g., `psdf1 + psdf2`) — disabled by default for a reason (expensive implicit join). Don't blindly flip the option to True.
- **Sorting just to look pretty** (`sort_values()` triggers a shuffle Exchange).
- **`DataFrame.rank()`** on large data without a `GroupBy` — collapses to one partition.

## Cross-references (do NOT expand here)

- **Pandas UDF (`@pandas_udf`)** is a **separate API** for vectorized Python UDFs. Different topic, different exam objective; will be covered in another skill.
- **Spark Connect** can host a `pyspark.pandas` workload like any PySpark workload. → see skill `spark-connect`.

## Key Takeaways

1. **`import pyspark.pandas as ps`** — convention is `ps` alias.
2. Ships **with PySpark since Spark 3.2** (Koalas merger via SPIP / Project Zen). No extra install.
3. **Three APIs** coexist; explicit conversions: `.to_pandas()`, `ps.from_pandas()`, `.to_spark()`, `.pandas_api()`.
4. **Preserve the index across Spark roundtrip** with `index_col=...` to avoid default-index overhead.
5. **Default index type is `'distributed-sequence'`** in Spark 3.5; alternatives are `'sequence'` (small data) and `'distributed'` (fastest, indeterministic).
6. **`compute.ops_on_diff_frames=False`** by default — guards you against implicit-join surprises.
7. **Don't use Python built-ins** (`max`, `for`, comprehensions) — use `.apply()` or vectorized methods.
8. **Always check `psdf.spark.explain()`**; use `.spark.local_checkpoint()` to break long lineages.
9. Why use it? **Pandas syntax + Spark scale + Catalyst optimization** (even faster than pandas on single machine for some workloads, per the 2021 benchmark).

## Sources
- https://spark.apache.org/docs/3.5.7/api/python/user_guide/pandas_on_spark/index.html
- https://spark.apache.org/docs/3.5.7/api/python/user_guide/pandas_on_spark/pandas_pyspark.html
- https://spark.apache.org/docs/3.5.7/api/python/user_guide/pandas_on_spark/options.html
- https://spark.apache.org/docs/3.5.7/api/python/user_guide/pandas_on_spark/best_practices.html
- https://www.databricks.com/blog/2021/10/04/pandas-api-on-upcoming-apache-spark-3-2.html

All content above is synthesized from the URLs in the Sources list — fetch them directly to regenerate.
