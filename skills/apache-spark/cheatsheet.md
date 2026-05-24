# Cheatsheet — Apache Spark (single-page exam reference)

## Execution hierarchy
**Application → Job (per action) → Stage (per shuffle) → Task (per partition per core)**

## Transformations
**Narrow** (no shuffle): `select`, `filter`, `where`, `map`, `union`, `withColumn`, `drop`, `withColumnRenamed`
**Wide** (shuffle): `groupBy`, `agg`, `orderBy`/`sort`, `join`, `distinct`, `repartition`, `pivot`

## Actions
`show`, `count`, `collect`, `take`, `first`, `save`, `write`, `foreach`, `reduce`

## Deployment modes (memorize)
| Mode | Driver | Executor | Cluster Manager |
|---|---|---|---|
| **Local** | single JVM | **same JVM** | host |
| Standalone | any node | each node | any host |
| YARN client | outside cluster | NodeManager | YARN RM |
| YARN cluster | YARN AppMaster | NodeManager | YARN RM |
| Kubernetes | K8s pod | K8s pod | K8s Master |

## Save modes
`overwrite` · `append` · `ignore` · `error`/`errorifexists` (default)

## Join types
`inner` (default) · `cross` · `outer`/`full`/`full_outer` · `left`/`left_outer` · `right`/`right_outer` · `left_semi` · `left_anti`

## Spark UI = port **4040**

## Key default configs
| Config | Default |
|---|---|
| `spark.sql.shuffle.partitions` | **200** |
| `spark.sql.files.maxPartitionBytes` | 128 MB |
| `spark.sql.autoBroadcastJoinThreshold` | 10 MB (-1 disables) |
| `spark.executor.memory` | 1 GB |
| `spark.driver.memory` | 1 GB |
| `spark.memory.fraction` | 0.6 |

## Executor memory layout
`300 MB reserved + 60% execution + 40% storage` (defaults; can borrow between exec/storage)

## StorageLevels
`MEMORY_ONLY` · `MEMORY_ONLY_SER` · `MEMORY_AND_DISK` (Python default) · `MEMORY_AND_DISK_SER` · `DISK_ONLY` · `OFF_HEAP` (+ `_2` replicas)

## Catalyst phases
1. **Analysis** (resolve via Catalog) → AST
2. **Logical optimization** (rule + cost based: predicate pushdown, projection pruning, …)
3. **Physical planning** (pick operators)
4. **Code generation** (Tungsten whole-stage codegen)

## Join strategies (auto-picked)
| Strategy | Trigger | Cost |
|---|---|---|
| **BHJ** | one side ≤ 10 MB | no shuffle (fastest) |
| **SMJ** | both large, sortable equi-join | shuffle + sort |
| **SHJ** | one side fits per partition | shuffle + hash |
| **BNLJ** | small side + non-equi | broadcast + nested loop |
| **Cartesian** | no join condition | quadratic |

## SQL join hints (Spark 3.0+)
`/*+ BROADCAST(t) */` · `/*+ MERGE(a,b) */` · `/*+ SHUFFLE_HASH(a,b) */` · `/*+ SHUFFLE_REPLICATE_NL(a,b) */`

## AQE configs (Spark 3.0+)
`spark.sql.adaptive.enabled` · `coalescePartitions.enabled` · `skewJoin.enabled`
At runtime: coalesce shuffle partitions · swap SMJ → BHJ · split skewed partitions

## Repartition vs Coalesce
| | Repartition | Coalesce |
|---|---|---|
| Shuffle | yes (wide) | no (narrow) |
| Direction | grow OR shrink | **shrink only** |
| Balanced | yes | possibly skewed |

## Structured Streaming 5-step
1. `spark.readStream.format(...)` → source
2. DataFrame transforms
3. `writeStream.format(...).outputMode(...)` → sink + mode
4. `.trigger(...).option("checkpointLocation", ...)` → trigger + checkpoint (required for exactly-once)
5. `.start()` → returns `StreamingQuery`

## Output modes
`append` (default, stateless / sinks like files) · `complete` (small aggregates) · `update` (most aggregations)

## Triggers
default (ASAP) · `processingTime="N seconds"` · `once` (single batch then stop) · `continuous` (experimental ms latency)

## Exactly-once needs all three
**Replayable source** + **deterministic compute** + **idempotent sink**

## Watermark pattern
```python
df.withWatermark("eventTime", "10 minutes")  \
  .groupBy(window("eventTime", "5 minutes"), key)  \
  .agg(...)
```
`withWatermark` BEFORE `groupBy`, on the SAME time col.

## Stream–stream joins
- **Inner**: watermark + time range optional (state unbounded if omitted)
- **Outer**: watermark + time range **mandatory**

## DataFrameReader / Writer fluent
```python
spark.read.format(...).option(...).schema(...).load(path)
df.write.format(...).option(...).mode(...).partitionBy(...).save(path)
df.write.bucketBy(N, "col").sortBy("col").saveAsTable("t")
```

## Managed vs Unmanaged tables
| | Managed | Unmanaged |
|---|---|---|
| Metadata | Spark | Spark |
| Data | **Spark** | **You** |
| DROP TABLE | deletes both | deletes metadata only |

## Temp vs Global temp view
| | Temp | Global Temp |
|---|---|---|
| Scope | single `SparkSession` | all sessions in app |
| Query | `SELECT * FROM v` | `SELECT * FROM global_temp.v` |

## Common Pandas UDF (Spark 3.0+ type hints)
```python
@pandas_udf("long")
def fn(s: pd.Series) -> pd.Series: return s * 2
```

## Debug Spark UI signals
- **Max task time >> median** → data skew
- **High GC time** → memory starvation
- **Shuffle read blocked time** → I/O bottleneck
- **Many tiny tasks** → too many partitions

## Shared variables (Sec 3.9)
| Variable | Direction | API |
|---|---|---|
| **Broadcast** (read-only) | driver → executors | `bc = sc.broadcast(v)` → `bc.value` on executors |
| **Accumulator** (write-only) | executors → driver | `a = sc.accumulator(0)` → `a.add(x)` on executors, `a.value` on driver |
- ⚠ Accumulators in transformations may over-count (re-execution); prefer actions.
- `pyspark.sql.functions.broadcast(df)` ≠ `sc.broadcast(v)` — the first is a join hint.

## Date/time functions (Sec 3.4)
| Operation | Function |
|---|---|
| Parse string → date | `to_date(col, fmt)` |
| Parse string → timestamp | `to_timestamp(col, fmt)` |
| Format date → string | `date_format(col, fmt)` |
| Epoch (long) → string | `from_unixtime(col, fmt)` |
| String → epoch (long) | `unix_timestamp(col, fmt)` |
| Extract component | `year`, `month`, `dayofmonth`, `dayofweek`, `dayofyear`, `weekofyear`, `quarter`, `hour`, `minute`, `second` |
| Add/subtract days | `date_add(d, n)`, `date_sub(d, n)` |
| Diff in days | `datediff(end, start)` |
| Month arithmetic | `months_between(end, start)`, `add_months(d, n)` |
| Current | `current_date()`, `current_timestamp()` |
- Format strings use Java `SimpleDateFormat` (`yyyy-MM-dd HH:mm:ss`).
- Wrong format → silent `null`. Spark 3.0+ uses stricter `DateTimeFormatter`.

## Logs & log level (Sec 4.3)
- Config file: `$SPARK_HOME/conf/log4j.properties` — `log4j.rootCategory=WARN`
- Programmatic: `spark.sparkContext.setLogLevel("WARN")`
- Executor logs (Standalone): `$SPARK_HOME/work/<app-id>/<exec-id>/{stdout,stderr}`
- Executor logs (YARN): `yarn logs -applicationId <id>`
- Executor logs (K8s): `kubectl logs <pod>`
- Quickest: Spark UI → **Executors** tab → stdout/stderr links per row

## Sample exam quick answers
| Q | Answer |
|---|---|
| Q1 partitioned overwrite | `df.write.mode("overwrite").partitionBy("country").parquet("/data/output")` |
| Q2 executor logs | Spark UI Stages tab → executor logs |
| Q3 replace col + rename | `withColumn("state", col("division")).drop("division").withColumnRenamed("mName","managerName")` |
| Q4 sort desc + schema + list | `orderBy(col("salary").desc(), col("age").desc()).collect()` + `printSchema()` + `[row.asDict() for row in result]` |
| Q5 `spark.sql.shuffle.partitions=200` | DFs split into 200 partitions during shuffling |
| Q6 drop rows with any null | `storesDF.na.drop()` |
| Q7 single-worker-node mode | **Local mode** |
| Q8 why streaming DF | Incremental updates without reprocessing full dataset |
| Q9 stateless UDF use | Custom logic without prior state |
| Q10 approx_count_distinct | HyperLogLog → avoids costly shuffle |
