# Chapter 7: Optimizing and Tuning Spark Applications

## Core Idea
This is the **single most exam-critical chapter** alongside ch 3 and 8. Master: (1) how/where to set configs, (2) executor memory layout, (3) shuffle partitions, (4) cache vs persist + StorageLevels, (5) join strategies (especially BHJ and SMJ), (6) Spark UI debugging signals (data skew, GC, shuffle).

## Frameworks Introduced

- **Three Config Layers** (precedence: lowest → highest):
  1. `conf/spark-defaults.conf`
  2. `spark-submit --conf k=v`
  3. `SparkSession.builder.config(...)` / `spark.conf.set(...)` in app
- **Executor Memory Layout**: 300 MB reserved + remaining split (default 60% execution / 40% storage); execution and storage can borrow from each other when free.
- **Join Strategy Decision Tree**: 5 algorithms — **BHJ (Broadcast Hash Join)**, **SHJ (Shuffle Hash Join)**, **SMJ (Shuffle Sort Merge Join)**, **BNLJ (Broadcast Nested Loop)**, **Cartesian**. Spark picks based on data sizes and the join condition.

## Key Concepts

- **`spark.sql.shuffle.partitions`** (default **200**): number of partitions after a wide transformation. Sample exam Q5 answer: it sets the partition count during shuffling.
- **`spark.sql.files.maxPartitionBytes`** (default **128 MB**): partition size when reading files.
- **`spark.sql.autoBroadcastJoinThreshold`** (default **10 MB**): auto-broadcast cutoff. Set to `-1` to disable BHJ → forces SMJ.
- **Dynamic Allocation**: `spark.dynamicAllocation.enabled=true` + `minExecutors`, `maxExecutors`, `schedulerBacklogTimeout`, `executorIdleTimeout`. Driver adds/removes executors based on load.
- **`cache()` vs `persist()`**: `cache()` = `persist(MEMORY_ONLY)` (Scala default) or `MEMORY_AND_DISK` (Python). `persist(StorageLevel.X)` lets you pick the level.
- **Partition = unit of parallelism**; aim for ≥ as many partitions as executor cores.
- **Spark UI port**: **4040** (driver host).
- **AQE (Adaptive Query Execution)**: introduced in Spark 3.0 — re-optimizes physical plan at runtime based on shuffle statistics (covered in Ch 12).

## Reference Tables

### StorageLevels (cache/persist) — exam-critical

| Level | Memory | Disk | Serialized | Notes |
|---|---|---|---|---|
| `MEMORY_ONLY` | ✓ | – | objects | Default in Scala `cache()`. If doesn't fit → recompute |
| `MEMORY_ONLY_SER` | ✓ | – | bytes | Compact; deser cost on read |
| `MEMORY_AND_DISK` | ✓ | spill | objects in mem, bytes on disk | Default in Python `cache()` |
| `MEMORY_AND_DISK_SER` | ✓ | spill | bytes | Compact, falls back to disk |
| `DISK_ONLY` | – | ✓ | bytes | Skip memory |
| `OFF_HEAP` | off-heap | – | bytes | Avoids GC |

All except `OFF_HEAP` have `_2` variants (replicate to 2 executors).

### Join Strategies

| Strategy | When chosen | Cost |
|---|---|---|
| **Broadcast Hash Join (BHJ)** | One side < `autoBroadcastJoinThreshold` (10 MB default) | No shuffle — fastest |
| **Shuffle Sort Merge Join (SMJ)** | Both sides large + sortable equi-join key | Shuffle + sort; default for large joins |
| **Shuffle Hash Join (SHJ)** | One side fits per partition; rarely auto-selected | Shuffle + hash table per partition |
| **Broadcast Nested Loop** | Small side + non-equi join | Broadcast + nested loop |
| **Cartesian (shuffle-and-replicated)** | No join condition (cross join) | Quadratic |

### Spark UI Tabs (6 in 2.x, 7 in 3.0+)

| Tab | What to look at |
|---|---|
| **Jobs** | Event timeline; long-duration jobs |
| **Stages** | DAG, per-task metrics; **max task time >> median = data skew**; **high GC = memory starvation**; **shuffle read blocked time = I/O bottleneck** |
| **Storage** | Cached tables/DataFrames; partitions in mem/disk |
| **Environment** | Config values actually in effect |
| **Executors** | Per-executor resource usage, GC time, shuffle |
| **SQL** | Physical plan with operator-level metrics (rows scanned, shuffle bytes) |
| **Structured Streaming** (3.0+) | Stream query metrics |

### Common Configs to Know

| Config | Default | Purpose |
|---|---|---|
| `spark.sql.shuffle.partitions` | 200 | Post-shuffle partition count |
| `spark.sql.files.maxPartitionBytes` | 128 MB | File-read partition size |
| `spark.sql.autoBroadcastJoinThreshold` | 10 MB | BHJ cutoff (-1 = disable) |
| `spark.executor.memory` | 1 GB | Executor JVM heap |
| `spark.driver.memory` | 1 GB | Driver JVM heap |
| `spark.memory.fraction` | 0.6 | Execution+storage fraction of executor mem |
| `spark.dynamicAllocation.enabled` | false | Turn on dynamic exec allocation |
| `spark.sql.adaptive.enabled` | false (3.0) | Enable AQE |

## Code Examples

```python
# 3 ways to set a config — in order of precedence
# 1) conf/spark-defaults.conf:     spark.sql.shuffle.partitions 5
# 2) CLI:                          spark-submit --conf spark.sql.shuffle.partitions=5
# 3) Programmatic (highest priority):
spark = (SparkSession.builder
         .config("spark.sql.shuffle.partitions", 5)
         .config("spark.executor.memory", "2g")
         .getOrCreate())

# Or modify at runtime
spark.conf.set("spark.sql.shuffle.partitions",
               spark.sparkContext.defaultParallelism)
spark.conf.get("spark.sql.shuffle.partitions")  # check
spark.conf.isModifiable("spark.sql.shuffle.partitions")  # True/False
```

```python
# Cache and persist
df.cache()         # MEMORY_AND_DISK in Python
df.count()         # materialize the cache (action required!)

from pyspark.storagelevel import StorageLevel
df.persist(StorageLevel.DISK_ONLY)
df.unpersist()

# Cache a SQL table
spark.sql("CACHE [LAZY] TABLE my_table")
spark.sql("UNCACHE TABLE my_table")
```

```python
# Force / disable broadcast join
from pyspark.sql.functions import broadcast
joined = playersDF.join(broadcast(clubsDF), "key")

# Disable BHJ entirely
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
```

```python
# Bucket to skip Exchange in SMJ
(usersDF.orderBy("uid")
   .write.format("parquet")
   .bucketBy(8, "uid")
   .mode("overwrite")
   .saveAsTable("UsersTbl"))

# Inspect physical plan
df.explain()             # short
df.explain("formatted")  # Spark 3.0 readable
# Modes: 'simple', 'extended', 'codegen', 'cost', 'formatted'
```

```python
# Repartition vs coalesce
df2 = df.repartition(100)       # wide (full shuffle); use to increase OR balance partitions
df3 = df.coalesce(10)           # narrow (no shuffle); only DECREASE; may produce skew
```

## Shared Variables: Broadcast Variables and Accumulators (exam Sec 3.9)

Spark has **two kinds of shared variables** for sending data between driver and executors:

### Broadcast variables (read-only, driver → executors)

A **broadcast variable** ships a read-only value **once** to each executor, where every task on that executor can read it. Without broadcasting, the closure would re-ship the value with every task.

```python
# Build a lookup dict on the driver
lookup = {"US": "United States", "IT": "Italy", "FR": "France"}

# Broadcast it to all executors
bc = spark.sparkContext.broadcast(lookup)

# Read on executors via .value
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

country_name = udf(lambda code: bc.value.get(code, "Unknown"), StringType())
df.withColumn("country", country_name("country_code")).show()

# Free the broadcast value when done (recommended for large broadcasts)
bc.unpersist()
```

**When to use**: small lookup tables, ML model weights, configuration dicts — anything read-only that would otherwise be serialized into every task closure.

**Note**: `pyspark.sql.functions.broadcast(df)` for **broadcast joins** is *different* — it's a hint to Catalyst to broadcast a DataFrame for BHJ. Same underlying mechanism, different API.

### Accumulators (write-only from executors, read from driver)

An **accumulator** is a write-only counter from the executor side, readable on the driver. Used for counting events, errors, or simple aggregates across tasks.

```python
# Create a long accumulator
acc = spark.sparkContext.accumulator(0)

def process(row):
    if row.status == "ERROR":
        acc.add(1)        # write-only from executor
    return row

df.rdd.foreach(process)
print(f"Errors: {acc.value}")   # readable on driver
```

**Caveats** (exam-relevant):
- Accumulators are updated **inside actions** reliably. If used in **transformations**, Spark may **re-execute the transformation** (e.g., on stage retry, failed task, or when computing the lineage) → accumulator may be **over-counted**. Rule: use only inside actions, or accept duplicates.
- Executors **cannot read** `acc.value` — only the driver can. Reading from inside a task is meaningless.
- Built-in: long (`accumulator(0)`) and double (`accumulator(0.0)`). Custom types via `AccumulatorParam` (Scala) — rarely needed in PySpark.

| Variable | Direction | Use case | Caveat |
|---|---|---|---|
| **Broadcast variable** | driver → executors (read-only) | ship small lookup once | unpersist large broadcasts |
| **Accumulator** | executors → driver (write-only) | counters, error counts | over-count risk in transformations |

## Driver / Executor Logs & log4j (exam Sec 4.3)

The Spark UI (port 4040) is the high-level view. Below it, raw **stdout/stderr log files** are where you read OOM stack traces, GC messages, executor failures.

### Log levels via `log4j.properties`

Spark uses **log4j**. Default config lives at `$SPARK_HOME/conf/log4j.properties` (copy from the `.template` if absent). To reduce default INFO noise:

```properties
# conf/log4j.properties
log4j.rootCategory=WARN, console
```

### Programmatic log level (per-session)

```python
spark.sparkContext.setLogLevel("WARN")
# Levels: ALL, TRACE, DEBUG, INFO, WARN, ERROR, FATAL, OFF
```

### Where log files live, by deployment mode

| Mode | Driver log | Executor log |
|---|---|---|
| **Local** | console (stdout/stderr of the python process) | same JVM — same console |
| **Standalone** | console (or `$SPARK_HOME/logs/` for daemons) | `$SPARK_HOME/work/<app-id>/<exec-id>/{stdout,stderr}` on each worker host |
| **YARN (client)** | console of the submitting client | `yarn logs -applicationId <id>` (after app finishes); during run via YARN ResourceManager UI |
| **YARN (cluster)** | inside YARN AppMaster container; access via `yarn logs -applicationId <id>` | same as YARN client |
| **Kubernetes** | `kubectl logs <driver-pod>` | `kubectl logs <executor-pod>` |

### Accessing logs from the Spark UI

Spark UI → **Executors** tab → each row has **stdout** / **stderr** links → direct view of the worker's log files. Fastest path during a running job.

### Diagnostic patterns

| Symptom | Where to look | Tell-tale signs |
|---|---|---|
| **OutOfMemoryError** | Executor stderr | `java.lang.OutOfMemoryError: Java heap space`, `GC overhead limit exceeded`. Increase `spark.executor.memory` or reduce partition size. |
| **Cluster underutilization** | Spark UI **Executors** tab | active tasks consistently < cores; many idle executors. Enable dynamic allocation or lower partition count. |
| **Slow task / data skew** | Spark UI **Stages** tab | one task much slower than median; high shuffle read. Repartition by a better key. |
| **Task failures** | Executor stderr + Spark UI Stages tab | retry count > 0; look at the stack trace. |
| **Lost executor** | Driver stdout | `ExecutorLost: Executor heartbeat timed out` — usually OOM-killed by OS. Check that executor's stderr. |

### Sample exam Q2 (verbatim) answer
> "Use the Spark UI to select the stage and view the executor logs directly from the stages tab" — this is option C in Q2 and is correct.

## Mental Models

- **"Cache needs an action to materialize"** — `cache()` is lazy; only the next action populates it.
- **"Broadcast = no shuffle"** — the small side ships to all executors; join happens locally.
- **"SMJ requires sortable + hashable equi-join key"** — non-equi join forces BNLJ or Cartesian.
- **"Bucketing pre-shuffles your data"** → skip the Exchange in future joins.
- **"Spark UI: max task >> median means skew"** → repartition by a better key or salt the join.
- **"Coalesce can only shrink"** — for growing partitions, use `repartition` (wide).

## Anti-patterns

- **Caching everything**: serialization/deser cost; memory pressure. Cache only what's repeatedly accessed.
- **Caching without an action**: `df.cache()` alone does nothing — needs `count()` or similar.
- **Using `coalesce(1)` on a large DF**: collapses to one task → no parallelism. Use `repartition` if you need balanced few partitions.
- **Leaving `spark.sql.shuffle.partitions` at 200 for tiny streaming workloads**: 200 partitions on 1MB data = micro-task overhead.
- **Broadcasting a large DataFrame**: OOM on the driver and every executor.
- **Skewed key for join/partitioning**: one task does most of the work → long tail.

## Key Takeaways

1. **`spark.sql.shuffle.partitions` defaults to 200** — Q5 on sample exam tests exactly this.
2. **3 ways to configure** Spark; programmatic wins precedence.
3. **Executor memory** = reserved 300 MB + 60% execution / 40% storage (default `spark.memory.fraction = 0.6`).
4. **Cache is lazy**; persist gives StorageLevel control.
5. **BHJ < 10 MB** auto; force with `broadcast()`; disable globally with threshold = -1.
6. **SMJ** = default for large joins; bucket data to skip Exchange.
7. **Spark UI port 4040**; key debug signals: skew (max≫median task), high GC, shuffle read blocked time.
8. **AQE** (Spark 3.0+) dynamically re-optimizes plans at runtime.
9. **Repartition (wide)** to balance/grow; **coalesce (narrow)** to shrink only.
10. **Shared variables** (Sec 3.9): `sc.broadcast(value)` ships read-only data driver→executors; `sc.accumulator(0)` ships write-only counters executors→driver. **Accumulator over-count risk** when used in transformations — prefer actions.
11. **Logs** (Sec 4.3): `log4j.properties` for static config, `sc.setLogLevel("WARN")` programmatic. Executor logs at `$SPARK_HOME/work/<app-id>/<exec-id>/{stdout,stderr}` on Standalone; YARN via `yarn logs -applicationId`; Spark UI Executors tab links directly.

## Connects To
- **Ch 2**: Jobs / Stages / Tasks vocabulary
- **Ch 3**: `explain()` reveals Catalyst's physical plan
- **Ch 5**: UDFs (closure capture vs broadcast variables)
- **Ch 12**: AQE deep dive
- **Exam Sec 3.9**: broadcast variables + accumulators (this chapter)
- **Exam Sec 4**: tuning, partitioning, repartition vs coalesce, data skew, shuffle reduction, AQE, **logging via Spark UI + raw executor logs (this chapter)**
