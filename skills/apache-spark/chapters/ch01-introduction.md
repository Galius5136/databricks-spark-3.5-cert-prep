# Chapter 1: Introduction to Apache Spark — A Unified Analytics Engine

## Core Idea
Apache Spark is a **unified engine** for large-scale distributed data processing, built on four pillars: **speed, ease of use, modularity, extensibility**. Unlike Hadoop MapReduce, intermediate results live in memory and computation is expressed as a DAG.

## Frameworks Introduced

- **Unified Stack**: one engine, one set of APIs, multiple workloads (batch, SQL, streaming, ML, graph). Replaces the bespoke-tool zoo (Hive, Storm, Impala, Mahout…).
- **Distributed Execution Model**: `Driver` → `Cluster Manager` → `Executors` → `Tasks on Partitions`. Always start mental models here.
- **DAG + Tungsten + Catalyst**: query plan → DAG → whole-stage code generation. Why Spark is fast.

## Key Concepts

- **RDD (Resilient Distributed Dataset)**: low-level fault-tolerant data abstraction; foundation for DataFrames/Datasets.
- **DataFrame / Dataset**: higher-level structured APIs built on RDDs (Ch 3 covers in depth).
- **SparkSession**: unified entry point (Spark 2.0+); subsumes `SparkContext`, `SQLContext`, `HiveContext`, `StreamingContext`. In the shell, available as global `spark`.
- **Cluster Manager**: allocates resources. Four supported: **Standalone, YARN, Mesos, Kubernetes**.
- **Executor**: JVM on a worker node; runs tasks; one executor per node in most deployments.
- **Partition**: physical data chunk; one core processes one partition at a time (parallelism unit).
- **Data Locality**: Spark prefers scheduling a task to the executor closest to its partition.

## Spark's Four Components (Unified Stack)

| Component | Purpose |
|---|---|
| **Spark SQL** | Structured data, SQL queries, DataFrames. ANSI SQL:2003-compliant. |
| **Spark MLlib** | ML algorithms on DataFrames (`spark.ml`); legacy RDD-based in `spark.mllib` (maintenance only). |
| **Structured Streaming** | Stream-as-unbounded-table; built on SQL engine; obviates DStreams. |
| **GraphX** | Graph algorithms (PageRank, Connected Components, Triangle Counting). |

## Reference Tables

### Deployment Modes Cheat Sheet (exam-critical)

| Mode | Driver | Executor | Cluster Manager |
|---|---|---|---|
| **Local** | Single JVM (laptop) | Same JVM as driver | Runs on same host |
| **Standalone** | Any node in cluster | Each node launches its own | Allocated arbitrarily to any host |
| **YARN (client)** | Runs on a client (outside cluster) | YARN NodeManager's container | YARN Resource Manager + Application Master |
| **YARN (cluster)** | Runs with YARN Application Master | Same as YARN client | Same as YARN client |
| **Kubernetes** | Runs in a K8s pod | Each worker in its own pod | Kubernetes Master |

**Local mode is the only mode where executors and driver share a single JVM.**

## Code Examples

```python
# Create a DataFrame and inspect partitions
log_df = spark.read.text("path/to/file").repartition(8)
print(log_df.rdd.getNumPartitions())  # 8

df = spark.range(0, 10000, 1, 8)  # 10K integers across 8 partitions
print(df.rdd.getNumPartitions())  # 8
```

```scala
// Build a SparkSession (Scala)
val spark = SparkSession.builder
  .appName("LearnSpark")
  .config("spark.sql.shuffle.partitions", 6)
  .getOrCreate()
```

## Mental Models

- **"Spark = compute, not storage"** → it decouples from storage (HDFS, S3, Kafka, Cassandra, JDBC, Kinesis…). Plug-and-play readers/writers.
- **"You declare what, not how"** → Structured APIs are declarative; Catalyst figures out execution.
- **"One executor core ⇄ one partition at a time"** → parallelism math is (executors × cores), partition count should match or exceed.

## Anti-patterns

- **Confusing `spark.mllib` (RDD) with `spark.ml` (DataFrame)**: only `spark.ml` is actively developed.
- **Treating Standalone and Local as the same**: Standalone is a *cluster manager*; Local runs everything in one JVM with no real distribution.
- **Ignoring data locality**: forcing data movement when an executor near the partition could've handled it.

## Key Takeaways

1. Spark's competitive edge over MapReduce: **in-memory intermediates** + **DAG scheduler** + **Tungsten code-gen**.
2. The four design pillars (Speed, Ease of Use, Modularity, Extensibility) shape every API decision.
3. `SparkSession` is the *only* entry point you need in Spark 2.x+.
4. Deployment-mode table — memorize it; exam asks specifics (e.g. "which mode runs driver+executor in a single JVM?" → Local).
5. Partition = unit of parallelism; partition count drives executor utilization.

## Connects To
- **Ch 2**: spinning up Spark and using the shells
- **Ch 3**: how Structured APIs (DataFrame/Dataset) work
- **Ch 7**: tuning partitions, executors, memory
- **Exam Sec 1 + Sec 6**: architecture and deployment modes
