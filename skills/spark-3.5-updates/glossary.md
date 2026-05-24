# Glossary — Spark 3.1 → 3.5 Updates

> All entries reflect features added in Spark 3.1–3.5. Spark 3.0 baseline is in the `apache-spark` skill. Spark 4.x is out of scope.

## Topic A — Pandas UDF & Arrow

**Apache Arrow** — Columnar in-memory format used as transport between JVM and Python in Pandas UDFs and Arrow Python UDFs. Min PyArrow version: 4.0.0. (Ch 1)

**`applyInPandas(func, schema)`** — Pandas Function API on `GroupedData` or `PandasCogroupedOps`. Each group/cogroup loaded into memory as a `pd.DataFrame`. (Ch 1)

**Arrow Python UDF** — New in **Spark 3.5**. Row-by-row Python UDF that uses Arrow only for transport. Activate via `@udf(returnType=..., useArrow=True)`. Better type coercion than default pickled UDF. (Ch 1)

**`cogroup().applyInPandas(func, schema)`** — Pandas Function API for joining two DataFrames via co-grouped keys, each cogroup processed by a Python function. (Ch 1)

**`functionType` (deprecated)** — Legacy parameter on `pandas_udf` taking a `PandasUDFType` enum. **Deprecated since Spark 3.0** in favor of type hints. (Ch 1)

**`mapInPandas(func, schema)`** — Pandas Function API on `DataFrame`. Maps iterator of `pd.DataFrame` batches → iterator of `pd.DataFrame`. Output length is free. (Ch 1)

**`pandas_udf`** — Decorator for vectorized Pandas UDF. Spark 3.0+ uses Python type hints to infer the UDF shape. (Ch 1)

**`PandasUDFType`** — Legacy enum (`SCALAR`, `SCALAR_ITER`, `GROUPED_AGG`, `GROUPED_MAP`, etc.). Deprecated; see Ch 1 for the type-hint mapping. (Ch 1)

**`self_destruct`** — Spark 3.2+ Arrow config (`spark.sql.execution.arrow.pyspark.selfDestruct.enabled`) that frees Arrow buffers during `toPandas()` for lower peak memory. Experimental. (Ch 1)

**Type hints (Pandas UDF)** — Python type annotations on the UDF function that determine Pandas UDF shape:
- `pd.Series, ... -> pd.Series` → Series-to-Series scalar
- `Iterator[pd.Series] -> Iterator[pd.Series]` → Iterator scalar
- `Iterator[Tuple[pd.Series, ...]] -> Iterator[pd.Series]` → Iterator multi-Series
- `pd.Series, ... -> Any` → grouped aggregate (Ch 1)

**`useArrow`** — Parameter on `pyspark.sql.functions.udf` (Spark 3.5). `True` → Arrow Python UDF; `False` → default pickled; `None` → fall back to `spark.sql.execution.pythonUDF.arrow.enabled`. (Ch 1)

## Topic B — New built-in functions (3.3 → 3.5)

**`array_append(col, x)`** — Append element to array. **Since 3.4.** (Ch 2)

**`array_compact(col)`** — Remove null values from array. **Since 3.4** (refined 3.5). (Ch 2)

**`array_insert(col, pos, x)`** — Insert at position. **Since 3.4** (3.5 validates non-zero index). (Ch 2)

**`array_prepend(col, x)`** — Add element to beginning of array. **Since 3.5.** (Ch 2)

**`array_size(col)`** — Array length. **Since 3.3.** (Ch 2)

**`assertDataFrameEqual(actual, expected)`** — Test utility for DataFrame equality (with custom precision). **Since 3.5.** (Ch 2)

**`contains(str, sub)`** — Case-sensitive substring check (function form). **Since 3.3.** (Ch 2)

**`convert_timezone(from, to, ts)`** — Timezone conversion. **Since 3.3.** (Ch 2)

**`DataFrame.offset(n)`** — Skip first N rows. **Since 3.5.** (Ch 2)

**`endswith(str, sub)`** — String suffix check (function form). **Since 3.3.** (Ch 2)

**`equal_null(a, b)`** — Null-safe equality (SQL `<=>`). **Since 3.4.** (Ch 2)

**`ilike(str, pattern)`** — Case-insensitive LIKE. **Since 3.3.** (Ch 2)

**`map_contains_key(map, key)`** — Check if map contains key. **Since 3.3.** (Ch 2)

**`mask(col, ...)`** — Data masking. **Since 3.4.** (Ch 2)

**`max_by` / `min_by`** — Pick value of one column where another is max/min. **Since 3.3.** (Ch 2)

**`median(col)`** — Median aggregate. **Since 3.4.** (Ch 2)

**`mode(col)`** — Most frequent value. **Since 3.4.** (Ch 2)

**`percentile_cont` / `percentile_disc`** — ANSI percentile aggregates. **Since 3.4** (`percentile_disc` and `percentile_cont` both also added incrementally; ANSI alias additions in 3.3 too). (Ch 2)

**`regexp_count` / `regexp_substr`** — Regex match counting / extraction. **Since 3.4.** (Ch 2)

**`split_part(str, delim, idx)`** — Extract idx-th piece. **Since 3.4** (also 3.3 as ANSI). (Ch 2)

**`startswith(str, sub)`** — String prefix check (function form). **Since 3.3.** (Ch 2)

**`timestampadd` / `timestampdiff`** — Add interval / compute difference. **Since 3.3.** (Ch 2)

**`unpivot` / `melt`** — Inverse of pivot. **Since 3.4.** (Ch 2)

## Topic C — AQE delta vs 3.0

**`forceOptimizeSkewedJoin`** — `spark.sql.adaptive.forceOptimizeSkewedJoin`. **Since 3.3.** Force skew handling even when it requires extra shuffle. Default false. (Ch 3)

**Local Shuffle Reader** — `spark.sql.adaptive.localShuffleReader.enabled`. **Since 3.0** but rarely named in the book. Reads shuffle data locally after SMJ→BHJ conversion. Default true. (Ch 3)

**`maxShuffledHashJoinLocalMapThreshold`** — `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold`. **Since 3.2.** When >0, enables SMJ → ShuffledHashJoin runtime conversion. Default 0 (disabled). (Ch 3)

**`parallelismFirst`** — `spark.sql.adaptive.coalescePartitions.parallelismFirst`. **Since 3.2.** Default `true` — ignores `advisoryPartitionSizeInBytes` to maximize parallelism. Set `false` to honor target size. (Ch 3)

**`rebalancePartitionsSmallPartitionFactor`** — `spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor`. **Since 3.3.** Merges small partition fragments during skew splitting. Default 0.2. (Ch 3)

**SMJ → ShuffledHashJoin** — Runtime join-strategy switch added in **Spark 3.2**, complementing the SMJ → BroadcastHashJoin path that existed in 3.0. Triggered by `maxShuffledHashJoinLocalMapThreshold`. (Ch 3)

**SPARK-33679** — JIRA ID for the change that made `spark.sql.adaptive.enabled` default to `true` starting **Spark 3.2.0**. (Ch 3)

**`spark.sql.adaptive.autoBroadcastJoinThreshold`** — AQE-specific broadcast threshold (**Since 3.2**). Overrides the static `spark.sql.autoBroadcastJoinThreshold` for runtime decisions when set. (Ch 3)

**`spark.sql.adaptive.optimizer.excludedRules`** — Comma-separated AQE rules to disable. **Since 3.1.** (Ch 3)

**`spark.sql.adaptive.customCostEvaluatorClass`** — Pluggable cost evaluator. **Since 3.2.** (Ch 3)

## Cross-references (don't duplicate here)

- **Pandas API on Spark (`pyspark.pandas`)** — different skill `pandas-on-spark`
- **Spark Connect** — different skill `spark-connect`
- **AQE 3.0 baseline + Spark UI signals** — `apache-spark/chapters/ch07-tuning.md` and `ch12-epilogue-spark-3.md`
