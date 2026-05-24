# Chapter 12: Epilogue — Apache Spark 3.0

## Core Idea
Spark 3.0 introduced four headline features that matter for the exam: **AQE (Adaptive Query Execution)**, **DPP (Dynamic Partition Pruning)**, **SQL join hints**, and **redesigned Pandas UDFs with Python type hints**. Also: accelerator-aware scheduler (GPUs), DataSourceV2 / Catalog Plugin API, and a new Structured Streaming UI tab.

> **Coverage gap warning**: This book (published 2020) does **not** cover **Spark Connect** (introduced in Spark 3.4, 2023). The Databricks Associate exam includes a Spark Connect section — you'll need external sources for that.

## Frameworks Introduced

- **Adaptive Query Execution (AQE)**: re-optimizes the physical plan at runtime using shuffle statistics. Can: (a) coalesce shuffle partitions, (b) switch SMJ → BHJ, (c) handle skew joins. Enable with `spark.sql.adaptive.enabled=true`.
- **Dynamic Partition Pruning (DPP)**: when joining a small dimension table to a large partitioned fact table, the dimension filter is **injected** into the fact table scan → only matching partitions are read.
- **Redesigned Pandas UDFs (type hints)**: declare input/output types via Python annotations; no more `PandasUDFType.SCALAR` etc.

## Key Concepts

- **Materialization point**: shuffle/broadcast exchange boundaries between stages — that's where AQE can re-examine stats and replan.
- **AQE configs**:
  - `spark.sql.adaptive.enabled` (master switch)
  - `spark.sql.adaptive.coalescePartitions.enabled` (merge small post-shuffle partitions)
  - `spark.sql.adaptive.skewJoin.enabled` (split skewed partitions)
- **DPP**: enabled by default; works best with star-schema queries on partitioned fact tables.
- **SQL join hints**: `MERGE` (SMJ), `BROADCAST` (BHJ), `SHUFFLE_HASH` (SHJ), `SHUFFLE_REPLICATE_NL` (Cartesian).
- **Accelerator-aware scheduler (Project Hydrogen)**: GPU resources via `spark.executor.resource.gpu.amount` + discovery script.
- **DataSourceV2 / Catalog Plugin API**: pluggable external catalogs (experimental in 3.0).
- **Structured Streaming UI tab**: new in Spark 3.0; shows input rate, process rate, batch duration.

## Reference Tables

### AQE — What it can do at runtime

| Optimization | Effect |
|---|---|
| Coalesce shuffle partitions | Reduces tiny partitions → fewer reducers |
| Switch SMJ → BHJ | If runtime stats show one side is now small enough |
| Skew join handling | Splits the skewed partition into smaller ones |

### SQL Join Hints (Spark 3.0+)

| Hint | Forces |
|---|---|
| `/*+ BROADCAST(t) */` | Broadcast Hash Join with `t` |
| `/*+ MERGE(a, b) */` | Shuffle Sort Merge Join |
| `/*+ SHUFFLE_HASH(a, b) */` | Shuffle Hash Join |
| `/*+ SHUFFLE_REPLICATE_NL(a, b) */` | Shuffle-and-replicate nested loop |

## Code Examples

```python
# Enable AQE (off by default in Spark 3.0; on by default in 3.2+)
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

```sql
-- SQL join hints
SELECT /*+ BROADCAST(customers) */ *
FROM customers, orders
WHERE orders.custId = customers.custId;

SELECT /*+ MERGE(a, b) */ id FROM a JOIN b ON a.key = b.key;
```

```python
# Redesigned Pandas UDF with type hints (Spark 3.0+)
import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("long")
def plus_one(v: pd.Series) -> pd.Series:
    return v + 1

df.withColumn("plus_one", plus_one("id")).show()
```

```python
# Iterator-based Pandas UDF (lets you load a model once per worker)
from typing import Iterator

@pandas_udf("long")
def predict(iterator: Iterator[pd.Series]) -> Iterator[pd.Series]:
    model = load_model()                # load once per worker
    for batch in iterator:
        yield model.predict(batch)
```

## Mental Models

- **"AQE = runtime Catalyst re-do"** — uses real numbers instead of estimates at shuffle boundaries.
- **"DPP = push the filter into the scan"** — dimension-table filter → fact-table partition pruning.
- **"Join hints override Catalyst"** — use sparingly; only when you know better than the optimizer.
- **"Iterator Pandas UDF = load once, score many"** — model setup amortized across batches per worker.

## Anti-patterns

- **Over-using join hints**: Catalyst is usually right. Hints fossilize a plan that may become wrong later.
- **Enabling AQE without coalesce + skew sub-settings**: most of the benefit comes from those two.
- **Loading a large model in a non-iterator Pandas UDF**: model is reloaded per batch → CPU/memory waste.

## Key Takeaways

1. **AQE** = runtime replanning at shuffle boundaries: coalesce, SMJ→BHJ swap, skew handling. Configure with `spark.sql.adaptive.*`.
2. **DPP** = inject dimension filter into fact-table scan → skip partitions. Default-enabled.
3. **SQL join hints** in Spark 3.0: `BROADCAST`, `MERGE`, `SHUFFLE_HASH`, `SHUFFLE_REPLICATE_NL`.
4. **Pandas UDFs with type hints** replace the old `PandasUDFType` boilerplate.
5. **Iterator Pandas UDFs** load model once per worker — critical for ML inference.
6. **Accelerator-aware scheduler** unlocks GPU usage in YARN/K8s/Standalone (experimental in 3.0).

## ⚠ Outside this book — important for the exam

- **Spark Connect** (Spark 3.4+, 2023): decouples client from cluster. The book does NOT cover this. Read the official docs at `spark.apache.org/docs/latest/spark-connect-overview.html` for exam Sec 6.
- **Pandas API on Spark** (`pyspark.pandas`): also added in Spark 3.2 (Koalas merged in). Not in this book; on the exam Sec 7. See `spark.apache.org/docs/latest/api/python/user_guide/pandas_on_spark/`.

## Connects To
- **Ch 5**: Pandas UDFs (now redesigned with type hints)
- **Ch 7**: AQE complements the static tuning approaches
- **Exam Sec 4 + Sec 6 + Sec 7**: AQE, Spark Connect (gap!), Pandas API on Spark (gap!)
