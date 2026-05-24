# Chapter 8: Structured Streaming

## Core Idea
**Stream-as-unbounded-table.** Same DataFrame API as batch, but processed incrementally in **micro-batches** by the Spark SQL engine. End-to-end **exactly-once guarantees** when source is replayable, transformations are deterministic, and sink is idempotent. **One of the most exam-heavy chapters** — sample exam Qs 8 and 9 come from here.

## Frameworks Introduced

- **5 Steps to a Streaming Query** (memorize):
  1. **Define input source** with `spark.readStream`
  2. **Transform data** with DataFrame ops
  3. **Define output sink + output mode** with `writeStream.format(...).outputMode(...)`
  4. **Specify processing details** — `trigger()` + `checkpointLocation`
  5. **Start the query** with `.start()` → returns a `StreamingQuery`

- **Exactly-once = 3 prerequisites**:
  - **Replayable source** (Kafka offsets, file listing) — can re-read last incomplete micro-batch
  - **Deterministic computation** — same input → same output
  - **Idempotent sink** — duplicate writes are ignored

- **Watermark Pattern**: `.withWatermark("eventTimeCol", "10 minutes").groupBy(window(...), key)` — bounds state size by dropping data older than `(maxEventTime - delay)`.

## Key Concepts

- **`spark.readStream`** → `DataStreamReader` (same shape as `DataFrameReader`).
- **`df.writeStream`** → `DataStreamWriter` (same shape as `DataFrameWriter`).
- **Checkpoint location**: HDFS-compatible directory storing progress. **Mandatory for exactly-once**; must be the same across restarts.
- **Stateless transformations**: `select()`, `filter()`, `map()` — no cross-row state needed.
- **Stateful transformations**: `groupBy().count()`, joins, dedup — require maintaining state across micro-batches.
- **StateStore**: managed key-value store backing stateful operators; checkpointed for fault tolerance.
- **Event time** vs **processing time**: event time = when event happened (in the record); processing time = when Spark sees it. Watermarks use event time.
- **Tumbling window**: non-overlapping fixed buckets (`window("eventTime", "5 minutes")`).
- **Sliding window**: overlapping buckets (`window("eventTime", "10 minutes", "5 minutes")`).
- **`mapGroupsWithState` / `flatMapGroupsWithState`**: arbitrary custom state (Scala/Java only).
- **`StreamingQuery.lastProgress()`**: returns micro-batch metrics (numInputRows, processedRowsPerSecond, etc.).

## Reference Tables

### Output Modes (exam-critical)

| Mode | What's written | Required for |
|---|---|---|
| **append** (default) | Only **new** rows since last trigger | Stateless queries; file sinks |
| **complete** | **All** rows of the result table | Aggregations where result table is small |
| **update** | Only rows **changed** since last trigger | Most aggregations; not for append-only file sinks |

**Word-count with groupBy** cannot use append (rows update). **Aggregation without watermark** cannot use append.

### Trigger Modes

| Trigger | Behavior |
|---|---|
| **Default** (no trigger) | Next micro-batch fires as soon as previous one finishes |
| **`processingTime="1 second"`** | Fixed interval between micro-batches |
| **`once`** | Process all available data in one batch, then stop (useful for scheduled jobs) |
| **`continuous`** (experimental, Spark 3.0+) | True low-latency (ms) — limited operator support |

### Sources / Sinks (built-in)

| Source/Sink | Replayable? | Idempotent sink? |
|---|---|---|
| **Kafka** | yes | yes |
| **File (Parquet/JSON/CSV/ORC)** | yes (file listing) | yes (`_spark_metadata` log) |
| **Socket** | **no** (testing only) | n/a |
| **Console** | n/a | **no** (testing only) |
| **Memory** | n/a | no |
| **Rate** | yes (synthetic) | n/a |
| **`foreachBatch` / `foreach`** | depends | depends — loses exactly-once |

### Supported Streaming Joins

| Left | Right | Inner | Left Outer | Right Outer | Full Outer |
|---|---|---|---|---|---|
| Stream | Static | ✓ | ✓ | ✗ | ✗ |
| Static | Stream | ✓ | ✗ | ✓ | ✗ |
| Stream | Stream | ✓ (watermark opt) | ✓ (watermark required) | ✓ (watermark required) | ✗ |

## Code Examples

```python
# 5-step streaming word count
from pyspark.sql.functions import split, col

lines = (spark.readStream                            # 1. source
         .format("socket")
         .option("host", "localhost")
         .option("port", 9999)
         .load())

words = lines.select(split(col("value"), "\\s").alias("word"))  # 2. transform
counts = words.groupBy("word").count()

streamingQuery = (counts.writeStream                  # 3. sink + mode
                  .format("console")
                  .outputMode("complete")
                  .trigger(processingTime="1 second") # 4. trigger
                  .option("checkpointLocation", "/tmp/ckpt")  # checkpoint
                  .start())                           # 5. start

streamingQuery.awaitTermination()
```

```python
# Aggregation with event-time window + watermark (sample exam Q8 territory)
(sensorReadings
 .withWatermark("eventTime", "10 minutes")
 .groupBy("sensorId", window("eventTime", "10 minutes", "5 minutes"))
 .mean("value"))
```

```python
# Streaming deduplication (Sec 5 exam objective)
# WITHOUT watermark — unbounded state risk
df.dropDuplicates("userId", "eventId")

# WITH watermark — bounded state
(df.withWatermark("eventTime", "1 hour")
   .dropDuplicates("userId", "eventTime"))
```

```python
# Stream–Stream join with watermarks + time range (mandatory for outer join)
impressionsWatermarked = impressions.withWatermark("impressionTime", "2 hours")
clicksWatermarked      = clicks.withWatermark("clickTime", "3 hours")

matched = impressionsWatermarked.join(
    clicksWatermarked,
    expr("""adId = adId AND
            clickTime BETWEEN impressionTime AND impressionTime + interval 1 hour"""),
    "leftOuter")
```

```python
# Query monitoring
q = streamingQuery
q.lastProgress       # dict / StreamingQueryProgress
q.status             # what the bg thread is doing now
q.stop()
q.awaitTermination(timeoutMillis=60000)
```

## Mental Models

- **"A stream is an unbounded table"** — same query you'd write on a table works on the stream; incremental updates are automatic.
- **"Without watermark, state grows forever"** — the engine doesn't know when to drop old groups.
- **"`withWatermark` before `groupBy`, on the same time column"** — order matters.
- **"Exactly-once needs all 3: replayable source + deterministic logic + idempotent sink"** — break any link and you get at-least-once.
- **"Stateless query → append; aggregation → complete or update"** — pick the mode that matches your operator.

## Anti-patterns

- **Using `socket` source or `console` sink in production**: not replayable / not idempotent → no exactly-once.
- **Forgetting checkpoint location**: no restart recovery → at-most-once.
- **Append mode on aggregation without watermark**: query fails — engine can't know when an aggregate is final.
- **Complete mode on time-window aggregation**: state never cleans up → memory grows forever.
- **`dropDuplicates` without watermark on long-running streams**: state grows forever.
- **Streaming outer joins without watermark + time-range condition**: required, not optional.
- **Calling `df.count()` directly on streaming DF**: not allowed — use `.groupBy().count()`.

## Key Takeaways

1. **5 steps**: source → transform → sink+mode → trigger+checkpoint → start.
2. **Output modes**: `append` (default, stateless), `complete` (small aggregates), `update` (most aggregations).
3. **Triggers**: default, `processingTime`, `once`, `continuous` (experimental).
4. **Checkpoint location** is mandatory for exactly-once; must be stable across restarts.
5. **Exactly-once** = replayable source + deterministic compute + idempotent sink.
6. **Watermark** = `(maxEventTime − delay)` threshold; bounds state size; must come before `groupBy` on same time col.
7. **Streaming joins**: stream-static = stateless; stream-stream needs watermarks (mandatory for outer joins).
8. **Streaming deduplication**: with or without watermark — without watermark, state is unbounded.
9. **`mapGroupsWithState` / `flatMapGroupsWithState`** = arbitrary custom state, **Scala/Java only**.
10. **Stateless UDF use case** (sample Q9): "apply custom logic without relying on prior transaction state" → no watermark, no state store.

## Connects To
- **Ch 2**: lazy evaluation + DAG (same engine)
- **Ch 3**: Catalyst optimizes streaming plans too
- **Ch 7**: tuning (shuffle partitions; lower default 200 for streaming)
- **Ch 9**: Delta Lake as a streaming source/sink with ACID
- **Exam Sec 5**: streaming engine, output modes/sinks, basic ops (select/window/aggregation), streaming deduplication (with/without watermark)
