# Chapter 2: Downloading Apache Spark and Getting Started

## Core Idea
Set up Spark locally, use the **interactive shells** (pyspark, spark-shell, spark-sql, sparkR), and master the **execution hierarchy** (Application → Job → Stage → Task) plus **transformations vs actions** with **lazy evaluation**. This chapter introduces the vocabulary the rest of the book and the exam assume.

## Frameworks Introduced

- **Execution Hierarchy** (exam-critical):
  - **Application** = driver + executors on cluster
  - **Job** = parallel computation triggered by an action
  - **Stage** = subset of a job; boundaries at shuffle/exchange points
  - **Task** = unit of work, one per partition, run on one executor core
- **Lazy Evaluation + Lineage**: transformations are recorded as a lineage DAG; actions trigger execution. Lineage = fault tolerance (replay to rebuild lost partitions).
- **Narrow vs Wide Transformations**: narrow = 1 input partition → 1 output partition (no shuffle); wide = shuffle/exchange required.

## Key Concepts

- **SparkSession**: in shells, available as `spark` (Python/Scala) and `sc` (legacy SparkContext alias). In apps, you build it yourself.
- **Action**: triggers execution. Examples: `show()`, `count()`, `collect()`, `take()`, `save()`.
- **Transformation**: returns a new DataFrame, evaluated lazily. Examples: `select()`, `filter()`, `groupBy()`, `orderBy()`, `join()`.
- **DataFrame immutability**: transformations never modify the original DF.
- **Spark UI**: web UI on **port 4040** by default (driver host). Shows stages, tasks, RDD/memory, SQL queries, environment, executors.
- **spark-submit**: the canonical way to run a packaged Spark app against any cluster manager.

## Reference Tables

### Transformations vs Actions (memorize)

| Transformations (lazy) | Actions (trigger execution) |
|---|---|
| `select()`, `filter()`, `where()` | `show()`, `count()`, `take()` |
| `groupBy()`, `agg()`, `orderBy()` | `collect()`, `first()` |
| `join()`, `union()`, `withColumn()` | `save()`, `write` |
| `map()`, `flatMap()` | `foreach()`, `reduce()` |

### Narrow vs Wide

| Narrow (no shuffle) | Wide (shuffle required) |
|---|---|
| `filter()`, `select()`, `map()`, `union()` | `groupBy()`, `orderBy()`, `join()`, `distinct()`, `repartition()` |
| 1 input partition → 1 output partition | Data exchanged across partitions/executors |
| Pipelined within a single stage | Forces a new stage boundary |

## Code Examples

```python
# Lazy: filter is recorded; nothing runs until count() fires
strings = spark.read.text("../README.md")
filtered = strings.filter(strings.value.contains("Spark"))
filtered.count()  # 20  — this action triggers everything
```

```python
# M&M counting — typical DataFrame pipeline pattern
from pyspark.sql import SparkSession
from pyspark.sql.functions import count

spark = (SparkSession.builder
         .appName("PythonMnMCount")
         .getOrCreate())

mnm_df = (spark.read.format("csv")
          .option("header", "true")
          .option("inferSchema", "true")
          .load(mnm_file))

count_mnm_df = (mnm_df
                .select("State", "Color", "Count")
                .groupBy("State", "Color")   # WIDE — shuffle
                .agg(count("Count").alias("Total"))
                .orderBy("Total", ascending=False))  # WIDE — shuffle

count_mnm_df.show(n=60, truncate=False)  # action
spark.stop()
```

```bash
# Submit a Python job
$SPARK_HOME/bin/spark-submit mnmcount.py data/mnm_dataset.csv

# Submit a packaged Scala JAR
$SPARK_HOME/bin/spark-submit --class main.scala.chapter2.MnMcount \
  jars/app.jar data/mnm_dataset.csv
```

## Mental Models

- **"Action = press Play"**: until an action fires, Spark just builds a query plan.
- **"Stage boundary = shuffle"**: when you see a wide transformation in your code, expect a new stage.
- **"DataFrames are immutable; lineage is recorded"** → that's why Spark can rebuild lost partitions without re-reading raw data.
- **"Executor cores × partitions = parallelism budget"**: 16-core executor → up to 16 tasks in parallel.

## Anti-patterns

- **Calling `collect()` on huge DataFrames**: drags the entire dataset to the driver → OOM.
- **Thinking transformations "do something"**: they only build the plan. Forgetting this leads to confusing perf debugging.
- **Mutating the source DataFrame in your head**: `df.filter(...)` doesn't change `df`; you need to assign the result.
- **Ignoring the difference between `show()` and `count()` for testing**: `show()` may use limit-pushdown and avoid full execution.

## Key Takeaways

1. Execution hierarchy: **Application → Job → Stage → Task** — exam loves this terminology.
2. **Lazy evaluation** is *the* core mental model: transformations record, actions execute.
3. Wide transformations cause **shuffles** = stage boundaries = expensive.
4. The Spark UI on **port 4040** is your debugging tool (Ch 7 covers in depth).
5. `spark-submit` is the canonical entry point — same command for any deployment mode.
6. **One task per partition, per core** — partition count drives parallelism.

## Connects To
- **Ch 3**: Structured APIs in depth (DataFrame, Dataset)
- **Ch 7**: Spark UI, tuning shuffle partitions, joins
- **Ch 8**: Streaming queries reuse the same lazy-eval model
- **Exam Sec 1**: execution hierarchy, lazy evaluation, actions vs transformations
