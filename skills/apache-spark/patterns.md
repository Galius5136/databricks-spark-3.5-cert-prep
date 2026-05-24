# Patterns — Apache Spark Techniques & Idioms

Concrete, recurring patterns from the book. Each has **When to use**, **How**, **Trade-offs**.

---

## Schema-first read

**When to use**: Reading any large file from a data source (especially CSV/JSON where schema isn't embedded).
**How**:
```python
schema = "id INT, ts TIMESTAMP, name STRING"   # DDL string
df = spark.read.schema(schema).csv("/path")
```
**Trade-offs**: Up-front schema definition vs zero-cost inference. For large files, inference triggers an extra scan job → always declare schema. Parquet doesn't need this (schema in footer).

---

## Partitioned overwrite write

**When to use**: Writing a DataFrame partitioned by a column, replacing existing data at that path.
**How** (sample exam Q1):
```python
df.write.mode("overwrite").partitionBy("country").parquet("/data/output")
```
**Trade-offs**: `overwrite` replaces ALL data at the path. To overwrite only matching partitions, set `spark.sql.sources.partitionOverwriteMode=dynamic`.

---

## Force a broadcast join

**When to use**: One table is small (≤ few hundred MB), the other is huge, and Catalyst isn't auto-broadcasting.
**How**:
```python
from pyspark.sql.functions import broadcast
joined = largeDF.join(broadcast(smallDF), "key")
```
Or via SQL hint: `SELECT /*+ BROADCAST(small) */ ...`.
**Trade-offs**: Avoids shuffle of the large side. OOM risk on driver and executors if the broadcast side is actually large. Bump `spark.sql.autoBroadcastJoinThreshold` instead of forcing if pattern recurs.

---

## Bucketed join (skip the Exchange)

**When to use**: Two large DataFrames repeatedly joined on the same key.
**How**:
```python
(usersDF.orderBy("uid")
   .write.format("parquet")
   .bucketBy(8, "uid")
   .saveAsTable("UsersTbl"))

(ordersDF.orderBy("users_id")
   .write.format("parquet")
   .bucketBy(8, "users_id")
   .saveAsTable("OrdersTbl"))

# Future joins skip the Exchange — straight to WholeStageCodegen
spark.table("UsersTbl").join(spark.table("OrdersTbl"), $"uid" === $"users_id")
```
**Trade-offs**: Up-front sort + write cost. Bucket count is fixed at write time. Only helps for equi-joins on the bucketed key.

---

## Cache with materialization

**When to use**: A DataFrame is accessed multiple times in the same job/session.
**How**:
```python
df.cache()
df.count()             # forces the cache to be materialized
df.repeatedQuery()...  # now hits the cache
```
**Trade-offs**: Memory pressure; serialization cost depending on StorageLevel. Skip if data is too big or accessed only once. Use `df.unpersist()` when done.

---

## Pandas UDF for fast Python UDFs

**When to use**: A custom Python transformation that can't use built-ins, on large data.
**How**:
```python
import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("long")
def cubed(s: pd.Series) -> pd.Series:
    return s * s * s

df.withColumn("c", cubed("id"))
```
**Trade-offs**: Vectorized via Arrow → much faster than row-by-row PySpark UDF. Still opaque to Catalyst. Prefer built-ins when available.

---

## Iterator Pandas UDF (load model once)

**When to use**: Distributed ML inference; model is expensive to load.
**How**:
```python
from typing import Iterator

@pandas_udf("double")
def predict(it: Iterator[pd.Series]) -> Iterator[pd.Series]:
    model = load_model()         # once per worker
    for batch in it:
        yield pd.Series(model.predict(batch.tolist()))
```
**Trade-offs**: Model loaded once per Python worker, amortized across all batches that worker sees.

---

## JDBC read with parallel partitions

**When to use**: Reading a large table from a relational DB into Spark.
**How**:
```python
df = (spark.read.format("jdbc")
      .option("url", "jdbc:postgresql://host/db")
      .option("dbtable", "schema.table")
      .option("user", "u").option("password", "p")
      .option("numPartitions", 10)
      .option("partitionColumn", "id")
      .option("lowerBound", 1)
      .option("upperBound", 1000000)
      .load())
```
**Trade-offs**: 10 parallel JDBC connections instead of 1. Pick `partitionColumn` with uniform distribution to avoid skew. Can overload the source DB if `numPartitions` is too high.

---

## Window function for top-N per group

**When to use**: "Top 3 destinations per origin", "latest record per user", etc.
**How**:
```sql
SELECT origin, destination, total, rank
FROM (
  SELECT origin, destination, total,
         dense_rank() OVER (PARTITION BY origin ORDER BY total DESC) AS rank
  FROM table
) t
WHERE rank <= 3
```
**Trade-offs**: Each window grouping must fit on one executor. Bound the input or partition smaller.

---

## Streaming query (5-step canonical pattern)

**When to use**: Any Structured Streaming pipeline.
**How**:
```python
lines = spark.readStream.format("kafka").option(...).load()           # 1. source
words = lines.select(split(col("value"), " ").alias("word"))          # 2. transform
counts = words.groupBy("word").count()

q = (counts.writeStream                                                # 3. sink + mode
      .format("delta")
      .outputMode("update")
      .trigger(processingTime="1 minute")                              # 4. trigger
      .option("checkpointLocation", "/ckpt")
      .start())                                                        # 5. start
q.awaitTermination()
```
**Trade-offs**: Must specify checkpoint location for exactly-once. Output mode must match operator (e.g., aggregation + no watermark cannot use append).

---

## Streaming dedup (with watermark)

**When to use**: Duplicate events from at-least-once sources (e.g., Kafka with retries).
**How**:
```python
deduped = (events
   .withWatermark("eventTime", "1 hour")
   .dropDuplicates(["userId", "eventId"]))
```
**Trade-offs**: Without watermark, dedup state grows forever. Watermark bounds state at the cost of dropping very-late duplicates.

---

## Stream–stream join with watermark + time range

**When to use**: Joining two real-time streams (e.g., impressions + clicks).
**How**:
```python
impr = impressions.withWatermark("impressionTime", "2 hours")
clk  = clicks.withWatermark("clickTime", "3 hours")

matched = impr.join(clk, expr("""
    adId = adId AND clickTime BETWEEN impressionTime
    AND impressionTime + interval 1 hour
"""), "inner")
```
**Trade-offs**: Watermark + time-range condition are **optional** for inner, **mandatory** for outer joins. Without them, state grows forever.

---

## ML pipeline with cross-validation

**When to use**: Any supervised model with hyperparameters to tune.
**How**:
```python
pipeline = Pipeline(stages=[indexer, assembler, lr])

paramGrid = (ParamGridBuilder()
   .addGrid(lr.regParam, [0.01, 0.1, 1.0])
   .addGrid(lr.maxIter, [10, 50])
   .build())

cv = CrossValidator(estimator=pipeline,
                    estimatorParamMaps=paramGrid,
                    evaluator=BinaryClassificationEvaluator(),
                    numFolds=5)

bestModel = cv.fit(train).bestModel
```
**Trade-offs**: K-fold = K × |grid| training runs. Expensive but defends against overfit to one split. Use `TrainValidationSplit` for cheaper alternative.

---

## Repartition vs Coalesce

**When to use**: Adjusting partition count to match workload.
**How**:
```python
df.repartition(100)              # wide shuffle; balanced; can grow OR shrink
df.repartition("col")            # hash-partition by col
df.coalesce(10)                  # narrow; only SHRINK; may produce skew
```
**Trade-offs**: `repartition` is expensive (full shuffle) but balanced. `coalesce` is cheap (just merges sibling partitions) but can leave you with skew. Use `coalesce(1)` only for tiny outputs.

---

## explain() before tuning

**When to use**: Anytime a query is slow or you want to verify a plan.
**How**:
```python
df.explain()                # short physical plan
df.explain(True)            # parsed + analyzed + optimized + physical
df.explain("formatted")     # Spark 3.0 readable
```
**Look for**:
- `Exchange` = shuffle (expensive)
- `BroadcastExchange` = small broadcast (good)
- `PushedFilters` = predicate pushdown (good)
- `*` prefix = whole-stage codegen (good)
- Mismatched join type (SortMergeJoin where BHJ would fit)
