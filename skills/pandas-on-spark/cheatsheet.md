# Cheatsheet — Pandas API on Spark (Sec 7 exam, Spark 3.5)

> Single-page reference. Scope: **`pyspark.pandas` only**. Pandas UDF is a separate skill. Spark Connect → see skill `spark-connect`.

## What it is
**Pandas API on Spark** = pandas-compatible DataFrame API that runs distributed on Spark. Import: `import pyspark.pandas as ps`. **Shipped with PySpark since Spark 3.2** (Koalas merger via SPIP / Project Zen, Oct 2021).

## Advantages (exam objective)
1. **Familiar pandas syntax at Spark scale** — change one import, scale to TBs
2. **No extra install** since 3.2
3. **Single-machine speedup** via Catalyst (~4× faster joins on 130 GB CSV per Databricks)
4. **Unified analytics** — SQL, Streaming, MLlib via the same DataFrames
5. **Lazy execution + Catalyst optimizer**
6. **All Spark features** apply (Web UI, AQE, deployment modes, history server)

## Three APIs, four conversions

| From → To | Method |
|---|---|
| pandas-on-Spark → pandas | `psdf.to_pandas()` ⚠️ collects to driver |
| pandas → pandas-on-Spark | `ps.from_pandas(pdf)` |
| pandas-on-Spark → PySpark | `psdf.to_spark(index_col='…')` |
| PySpark → pandas-on-Spark | `sdf.pandas_api(index_col='…')` |

**Always pass `index_col`** on the Spark roundtrip to avoid default-index regeneration cost.

## Options API
```python
import pyspark.pandas as ps

ps.options.display.max_rows               # attribute
ps.get_option("display.max_rows")
ps.set_option("display.max_rows", 50)
ps.reset_option("display.max_rows")

with ps.option_context("compute.max_rows", 5000):
    ...
```

## Options to know (Spark 3.5 defaults)

| Option | Default | Notes |
|---|---|---|
| `display.max_rows` | 1000 | repr/output cap |
| `compute.max_rows` | 1000 | shortcut threshold (collect→pandas for speed) |
| `compute.shortcut_limit` | 1000 | rows used to infer schema for shortcut |
| `compute.ops_on_diff_frames` | **False** | opt in for cross-DF ops; expensive implicit join |
| `compute.default_index_type` | **`'distributed-sequence'`** | also: `'sequence'`, `'distributed'` |
| `compute.ordered_head` | False | True = deterministic but slower `head()` |
| `compute.eager_check` | True | upfront validation (extra Spark job) |
| `compute.isin_limit` | 80 | `isin(list)` ≥ threshold → broadcast join |
| `plotting.backend` | `'plotly'` | or `'matplotlib'` |

## Three index types

| Value | Distribution | Sequential? | Perf | When |
|---|---|---|---|---|
| `'sequence'` | single partition | yes | slow on large | small data |
| **`'distributed-sequence'`** | distributed | yes | medium | **3.5 default** |
| `'distributed'` | distributed | **no** | fastest | when index values don't matter |

⚠️ Never combine `'distributed'` with `compute.ops_on_diff_frames=True`.

## Best-practice quickrefs

| Need | Use |
|---|---|
| Configure Spark | Build `SparkSession` BEFORE `import pyspark.pandas` |
| Enable Arrow | `.config("spark.sql.execution.arrow.pyspark.enabled", "true")` |
| See the plan | `psdf.spark.explain()` |
| Truncate lineage | `psdf.spark.local_checkpoint()` or `.checkpoint()` |
| Avoid SinglePartition | use `GroupBy.rank()`, not `DataFrame.rank()` |
| Loop over a Series | use `.apply(fn)` with return type hint, NOT `for x in ps_series:` |
| Find max/min/sum | `.max()` / `.min()` / `.sum()` — NOT `max(s)` |
| Temporary option change | `with ps.option_context(...)` |

## Top anti-patterns

- `max(ps_series)` / `for v in ps_series:` — no `__iter__` on purpose
- `.to_pandas()` on multi-GB data — driver OOM
- `'distributed'` index + `ops_on_diff_frames=True` — wrong results
- Duplicate column names (`["a","a"]`) — Spark SQL rejects
- `__foo__` reserved columns — internal use
- `DataFrame.rank()` on big data — single-partition shuffle
- Toggling `compute.ops_on_diff_frames=True` to "just make it work" — implicit expensive join

## Exam Sec 7 quick mapping

| Sec 7 objective | Covered where |
|---|---|
| "Explain advantages of using Pandas API on Spark" | This skill |
| "Create and invoke Pandas UDF" | **Different skill** (Pandas UDF is separate from `pyspark.pandas`) |

## Cross-references (do NOT memorize from this skill)

- **Pandas UDF (`@pandas_udf`)** — vectorized UDFs using Arrow. Same exam section but a different topic; see the dedicated skill when available.
- **Spark Connect** — `pyspark.pandas` works over Spark Connect transparently. See skill `spark-connect`.

## ⚠ Post-3.5 (NOT in exam scope)
- Any pandas API surface enhancements added in **Spark 4.0+** are out of scope. The 3.5 surface is the canonical exam target.
- The Spark 4.x `pyspark.pandas` defaults may differ; assume the **3.5 defaults** above for the exam.
