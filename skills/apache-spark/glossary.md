# Glossary — Apache Spark

Compact alphabetical reference. Chapter numbers in parens point to the file with deeper coverage.

**Action** — Operation that triggers execution of recorded transformations. `show`, `count`, `collect`, `take`, `save`. (Ch 2)

**Adaptive Query Execution (AQE)** — Runtime re-optimization at shuffle boundaries; coalesces partitions, swaps SMJ→BHJ, handles skew. `spark.sql.adaptive.enabled`. (Ch 12)

**Append mode** — Output mode writing only new rows since last trigger. Default. Not allowed for aggregations without watermark. (Ch 8)

**Application** — A user program built on Spark: driver + executors. (Ch 2)

**Broadcast Hash Join (BHJ)** — Join strategy where the smaller side is broadcast to all executors; no shuffle. Triggered when one side < `spark.sql.autoBroadcastJoinThreshold` (default 10 MB). (Ch 7)

**Accumulator** — Write-only shared variable from executors, readable on driver. `sc.accumulator(0)` + `.add(x)`; read with `.value`. Over-count risk if used inside transformations (re-execution on retry). Best used inside actions. (Ch 7)

**Broadcast variable** — Read-only variable shipped once to each executor and reused across tasks. `sc.broadcast(value)` + `.value` on executors. Different from `pyspark.sql.functions.broadcast(df)` which hints Catalyst to use BHJ. (Ch 1, Ch 7)

**Bucketing** — Pre-sorting and partitioning data into N buckets by a column so future joins skip the Exchange. `bucketBy(8, "col")`. (Ch 7)

**Cache** — `df.cache()` = `persist(MEMORY_AND_DISK)` in Python; lazy — needs an action to materialize. (Ch 7)

**Catalog** — Spark SQL metadata registry (tables, columns, functions). `spark.catalog.listTables()`. (Ch 4)

**Catalyst Optimizer** — 4-phase query optimizer: Analysis → Logical optimization → Physical planning → Code generation. (Ch 3)

**Checkpoint location** — HDFS-compatible directory where a streaming query saves its progress; required for exactly-once across restarts. (Ch 8)

**Cluster manager** — Allocates resources for the cluster. Spark supports Standalone, YARN, Mesos, Kubernetes. (Ch 1)

**Coalesce** — Narrow transformation that reduces partitions without shuffle. Cannot increase. (Ch 7)

**Complete mode** — Output mode writing the entire result table every trigger. Use for small aggregates. (Ch 8)

**Continuous trigger** — Experimental Spark 3.0 streaming mode for ms latency; limited operator support. (Ch 8)

**DAG (Directed Acyclic Graph)** — Spark's execution plan for a job. (Ch 1)

**Date/time functions** — Parse: `to_date(col, fmt)`, `to_timestamp(col, fmt)`. Format: `date_format(col, fmt)`. Epoch ↔ string: `unix_timestamp`, `from_unixtime`. Extract: `year`, `month`, `dayofmonth`, `dayofweek`, `dayofyear`, `weekofyear`, `quarter`, `hour`, `minute`, `second`. Arithmetic: `date_add`, `date_sub`, `datediff`, `months_between`, `add_months`. Format strings use Java `SimpleDateFormat`. (Ch 5)

**DataFrame** — Distributed in-memory table with named typed columns. `Dataset[Row]` in Scala. (Ch 3)

**DataFrameReader** — Fluent reader: `spark.read.format(...).option(...).schema(...).load(...)`. (Ch 4)

**DataFrameWriter** — Fluent writer: `df.write.format(...).option(...).mode(...).save(...)`. (Ch 4)

**Dataset** — Typed DataFrame; Scala/Java only; uses encoders. `df.as[T]`. (Ch 6)

**DDL string** — Compact schema syntax: `"col1 INT, col2 STRING"`. Alternative to `StructType`. (Ch 3)

**Delta Lake** — Open-source lakehouse storage layer (Parquet + JSON transaction log) with ACID, time travel, MERGE. (Ch 9)

**Deployment mode** — How driver/executor/cluster-manager are placed: Local, Standalone, YARN (client/cluster), Kubernetes. (Ch 1)

**Driver** — Coordinates the application: builds DAG, schedules tasks, talks to cluster manager. (Ch 1)

**Dynamic allocation** — Driver requests/releases executors based on backlog. `spark.dynamicAllocation.enabled`. (Ch 7)

**Dynamic Partition Pruning (DPP)** — Injects dimension-table filter into fact-table scan during a broadcast join → skips partitions. Spark 3.0+, default on. (Ch 12)

**Encoder** — Fast SerDe between Tungsten binary format and JVM objects for Dataset[T]. (Ch 6)

**Exactly-once** — Guarantee that each input record produces output as if processed exactly once. Requires replayable source + deterministic compute + idempotent sink. (Ch 8)

**Executor** — JVM on a worker node; runs tasks; one per node typically. (Ch 1)

**Execution hierarchy** — Application → Job → Stage → Task. (Ch 2)

**Explain** — `df.explain([mode])` prints query plans. Modes: `simple`, `extended`, `codegen`, `cost`, `formatted`. (Ch 3, Ch 7)

**foreachBatch / foreach** — Streaming sinks for arbitrary outputs; you must implement idempotency yourself. (Ch 8)

**GraphX** — Spark's graph processing library (PageRank, Connected Components, Triangle Counting). (Ch 1)

**Global temp view** — View visible across SparkSessions in the same app. Query via `global_temp.viewname`. (Ch 4)

**Higher-order function** — SQL/DataFrame functions on array columns: `transform`, `filter`, `exists`, `reduce`, `aggregate`. (Ch 5)

**Job** — Parallel computation triggered by an action. (Ch 2)

**Join types** — `inner` (default), `cross`, `outer`, `full`, `full_outer`, `left`, `left_outer`, `right`, `right_outer`, `left_semi`, `left_anti`. (Ch 5)

**Lakehouse** — Storage paradigm: ACID transactional layer (Delta/Iceberg/Hudi) on top of cheap data lake files. (Ch 9)

**Lazy evaluation** — Transformations are recorded as lineage; only actions trigger execution. (Ch 2)

**log4j.properties** — Spark logging configuration at `$SPARK_HOME/conf/log4j.properties`. Set `log4j.rootCategory=WARN` to silence INFO. Per-session override: `sc.setLogLevel("WARN")`. (Ch 7)

**Logs (driver/executor)** — Driver log lives in the submission terminal (Local/Standalone client) or YARN AppMaster (Cluster mode) or `kubectl logs <driver-pod>` (K8s). Executor logs at `$SPARK_HOME/work/<app-id>/<exec-id>/{stdout,stderr}` on Standalone workers, or via `yarn logs -applicationId` on YARN. Spark UI Executors tab links directly to per-executor stdout/stderr. (Ch 7)

**Lineage** — Recorded DAG of transformations; used to rebuild lost partitions. (Ch 2)

**Local mode** — Driver and executors share one JVM on one host. (Ch 1)

**Managed table** — Spark owns both metadata and data; `DROP TABLE` removes both. (Ch 4)

**Metastore** — Hive metastore at `/user/hive/warehouse` by default; override via `spark.sql.warehouse.dir`. (Ch 4)

**Micro-batch** — Spark's stream-processing model: continuous series of small batch jobs. (Ch 8)

**MLflow** — Open-source MLOps platform: Tracking, Projects, Models, Registry. (Ch 11)

**MLlib** — Spark's ML library. Active dev in `spark.ml` (DataFrame); legacy `spark.mllib` (RDD). (Ch 10)

**Narrow transformation** — One input partition → one output partition; no shuffle. `filter`, `select`, `map`. (Ch 2)

**Output mode** — `append`, `complete`, `update` for Structured Streaming. (Ch 8)

**Pandas API on Spark** — `pyspark.pandas` (formerly Koalas, merged in Spark 3.2). Drop-in pandas API distributed via Spark. *Not in book.*

**Pandas UDF (vectorized UDF)** — UDF that operates on `pd.Series`/`pd.DataFrame` using Apache Arrow. `@pandas_udf` decorator. Faster than row-by-row PySpark UDF. (Ch 5, Ch 12)

**Parquet** — Default columnar file format. Self-describing schema, compressed, supports predicate pushdown. (Ch 4)

**Partition** — Atomic unit of parallelism in Spark; one task per partition per core. (Ch 1, Ch 7)

**`partitionBy`** — Writer option that creates directory-based partitions: `.../col=val/...`. (Ch 4)

**Persist** — `df.persist(StorageLevel.X)`. More control than `cache()`. (Ch 7)

**Pivot** — Rotate column values into multiple columns with aggregation. `df.groupBy(...).pivot("col").agg(...)`. (Ch 5)

**Processing time trigger** — `trigger(processingTime="N seconds")`. Fixed micro-batch interval. (Ch 8)

**RDD (Resilient Distributed Dataset)** — Low-level data abstraction. 3 characteristics: dependencies, partitions, compute function. (Ch 1, Ch 3)

**Repartition** — Wide transformation; can increase or balance partitions. Triggers shuffle. (Ch 7)

**Save modes** — `overwrite`, `append`, `ignore`, `error`/`errorifexists` (default). (Ch 4)

**Shuffle** — Cross-executor data exchange between stages. Triggered by wide transformations. (Ch 2, Ch 7)

**Shuffle Sort Merge Join (SMJ)** — Default join for two large sortable-keyed datasets. Sort + merge phases. (Ch 7)

**Spark Connect** — Spark 3.4+ client-cluster decoupling protocol. *Not in book.*

**SparkSession** — Unified entry point (Spark 2.0+). Subsumes SparkContext, SQLContext, HiveContext. (Ch 1)

**Spark UI** — Web UI on port 4040: Jobs / Stages / Storage / Environment / Executors / SQL / (Streaming in 3.0+). (Ch 2, Ch 7)

**spark-submit** — CLI to launch a packaged Spark app against any cluster manager. (Ch 2)

**`spark.sql.shuffle.partitions`** — Default 200; partitions after a shuffle. (Ch 7)

**Stage** — Subset of a job; boundaries at shuffle/exchange points. (Ch 2)

**StateStore** — Backing store for stateful streaming operators (aggregations, joins, dedup). Checkpointed. (Ch 8)

**Stateful transformation** — Requires cross-row state: `groupBy().count()`, joins, dedup. (Ch 8)

**Stateless transformation** — Each row processed independently: `select`, `filter`, `map`. (Ch 8)

**StorageLevel** — Cache policy: `MEMORY_ONLY`, `MEMORY_AND_DISK`, `DISK_ONLY`, `MEMORY_AND_DISK_SER`, `OFF_HEAP`, plus `_2` replicas. (Ch 7)

**Structured APIs** — DataFrame + Dataset (built on Spark SQL engine). (Ch 3)

**Structured Streaming** — Stream-as-unbounded-table API built on Spark SQL. (Ch 8)

**Task** — Unit of execution; one per partition, runs on one executor core. (Ch 2)

**Temp view** — Session-scoped view: `df.createOrReplaceTempView("name")`. (Ch 4)

**Transformation** — Lazy operation returning a new DataFrame: `select`, `filter`, `groupBy`, `join`. (Ch 2)

**Trigger** — Streaming control: default, `processingTime`, `once`, `continuous`. (Ch 8)

**Tumbling window** — Non-overlapping fixed-duration time bucket. `window("eventTime", "5 minutes")`. (Ch 8)

**Tungsten** — Spark's execution engine using off-heap memory, columnar layout, whole-stage codegen, SIMD. (Ch 3, Ch 6)

**UDF (User-Defined Function)** — Custom Python/Scala function; opaque to Catalyst; per-session, not persisted. (Ch 5)

**Unmanaged table** — Spark owns metadata only; data lives at your path. `DROP TABLE` removes only metadata. (Ch 4)

**Update mode** — Output mode writing only rows changed since last trigger. (Ch 8)

**`VectorAssembler`** — Combines multiple feature columns into one vector column for MLlib. (Ch 10)

**Watermark** — `(maxEventTime − delay)` threshold; bounds streaming state size. `.withWatermark("col", "10 minutes")` before `groupBy`. (Ch 8)

**Whole-stage codegen** — Tungsten optimization that collapses a query stage into a single JVM function. (Ch 3)

**Wide transformation** — Output partition depends on multiple input partitions; triggers shuffle. `groupBy`, `orderBy`, `join`, `distinct`. (Ch 2)

**Window function** — Computes a value per row over a window: `rank`, `dense_rank`, `lag`, `lead`. (Ch 5)
