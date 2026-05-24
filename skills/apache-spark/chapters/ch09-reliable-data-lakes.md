# Chapter 9: Building Reliable Data Lakes with Apache Spark

## Core Idea
Three storage paradigms exist: **databases** (ACID, but expensive to scale), **data lakes** (cheap, scalable, but no ACID), and the new **lakehouse** (ACID + open formats + scalable storage). Spark is the unified compute engine across all three. Open source lakehouse formats: **Delta Lake, Apache Iceberg, Apache Hudi**.

> **Exam note**: Not directly on the Databricks Associate Developer exam. Skim for context unless going deeper into Databricks platform work.

## Frameworks Introduced

- **Storage Solution Trade-off Matrix**: scalability vs ACID vs format openness vs workload diversity.
- **Lakehouse**: log-based transactional layer on top of data lake files; provides ACID + schema enforcement + time travel + concurrent upserts/deletes on open formats.

## Key Concepts

- **OLTP vs OLAP**: Spark targets **OLAP** (analytical, throughput-oriented, bulk scans). For OLTP (low-latency, high-concurrency single-record ops), use a database.
- **Database limitations**: hard to scale out; locked into proprietary formats; weak for non-SQL workloads (ML, streaming).
- **Data lake limitations**: no atomicity (failed writes leave corrupt files), no isolation (concurrent writers can clash), no schema enforcement (silent corruption).
- **Lakehouse properties**: ACID transactions, schema enforcement, time travel, upserts/deletes, open formats, governance.
- **Delta Lake**: open-source storage layer (Parquet + transaction log `_delta_log/`); built by Databricks; deep Spark integration.
- **Apache Hudi**: upsert-focused; record-level indexing.
- **Apache Iceberg**: table format with snapshot-based versioning; engine-agnostic.

## Reference Tables

### When to use what

| Need | Use |
|---|---|
| High-concurrency reads/writes on individual records | Database (OLTP) |
| Large-scale analytical scans on structured data | Database (OLAP) or Lakehouse |
| Cheap storage for raw, mixed-format data | Data Lake |
| ACID on cheap storage + ML/streaming/SQL together | **Lakehouse** (Delta / Iceberg / Hudi) |

### Lakehouse formats — quick comparison

| | Delta Lake | Apache Iceberg | Apache Hudi |
|---|---|---|---|
| Origin | Databricks | Netflix | Uber |
| File format | Parquet + JSON log | Parquet/ORC/Avro + manifest | Parquet/ORC + timeline |
| Sweet spot | Spark-native ACID | Engine-agnostic | Upsert-heavy CDC |
| Time travel | yes | yes | yes |
| MERGE INTO | yes | yes | yes |

## Code Examples

```python
# Read/write a Delta table (after pip install delta-spark and Delta config)
df.write.format("delta").mode("overwrite").save("/path/to/delta")

deltaDF = spark.read.format("delta").load("/path/to/delta")

# Time travel
df_v3 = spark.read.format("delta").option("versionAsOf", 3).load("/path")
df_old = (spark.read.format("delta")
              .option("timestampAsOf", "2025-01-01")
              .load("/path"))
```

```python
# Delta merge (upsert) — typical CDC pattern
from delta.tables import DeltaTable

target = DeltaTable.forPath(spark, "/path/to/target")
(target.alias("t")
  .merge(updates.alias("s"), "t.id = s.id")
  .whenMatchedUpdateAll()
  .whenNotMatchedInsertAll()
  .execute())
```

## Mental Models

- **"Database = compute and storage coupled"** — fast but rigid.
- **"Data lake = storage and compute decoupled"** — flexible but no ACID.
- **"Lakehouse = transaction log on top of a data lake"** — get ACID back without giving up open formats.
- **"Spark is the polyglot OLAP engine"** — reads from all three paradigms.

## Anti-patterns

- **Using a data lake for high-concurrency record updates**: no isolation → corrupted state. Use a database or lakehouse.
- **Treating Spark like an OLTP engine**: it's built for throughput, not latency on single-record CRUD.
- **Writing without schema enforcement on a data lake**: silent type drift → broken downstream queries.
- **Mixing Delta and non-Delta writers on the same table**: lakehouse guarantees only hold within Delta-aware writers.

## Key Takeaways

1. **OLTP → database; OLAP → Spark + (database, data lake, or lakehouse)**.
2. **Data lakes give you scale and open formats but no ACID**.
3. **Lakehouses (Delta, Iceberg, Hudi)** add ACID, schema enforcement, time travel, upserts/deletes on top of open file formats.
4. **Delta Lake = Parquet + `_delta_log/` JSON transaction log**.
5. Spark integrates natively with all three lakehouse formats via the data source API.

## Connects To
- **Ch 4**: Parquet (underlying file format for Delta)
- **Ch 8**: Structured Streaming can read/write Delta tables with exactly-once
- **Exam**: not directly tested — skip if time-constrained
