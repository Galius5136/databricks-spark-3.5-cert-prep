# Cheatsheet — Spark 3.1 → 3.5 Updates (exam reference)

> Single-page reference for the deltas not covered by the Damji book. Cross-link to `apache-spark` skill for 3.0 baseline.

## Topic A — Pandas UDF & Arrow

### 4 Pandas UDF type-hint shapes (memorize)
| # | Type hint | Use |
|---|---|---|
| 1 | `pd.Series, ... -> pd.Series` | Series-to-Series (scalar) |
| 2 | `Iterator[pd.Series] -> Iterator[pd.Series]` | Iterator (one column, per-worker state) |
| 3 | `Iterator[Tuple[pd.Series, ...]] -> Iterator[pd.Series]` | Iterator (multi-column) |
| 4 | `pd.Series, ... -> Any` | Grouped aggregate / window |

### Legacy → modern mapping (book Damji ch.5 → Spark 3.0+)
| Legacy `PandasUDFType` | Modern |
|---|---|
| `SCALAR` | type hint #1 |
| `SCALAR_ITER` | type hint #2 |
| `GROUPED_AGG` | type hint #4 |
| `GROUPED_MAP` | **`groupby().applyInPandas(func, schema)`** (Function API, not `@pandas_udf`) |

### Pandas Function APIs (operate on whole DataFrames)
| Method | Signature |
|---|---|
| `df.mapInPandas(func, schema)` | iterator pd.DataFrame → iterator pd.DataFrame; variable-length output |
| `df.groupby(k).applyInPandas(func, schema)` | one pd.DataFrame per group |
| `df.groupby(k).cogroup(other.groupby(k)).applyInPandas(func, schema)` | two pd.DataFrames per cogroup |

### Arrow Python UDF (Spark 3.5)
```python
@udf(returnType="int", useArrow=True)   # row-by-row, Arrow transport
def f(s): return len(s)
```
- `useArrow=True/False/None`; `None` falls back to `spark.sql.execution.pythonUDF.arrow.enabled`
- Better type coercion than default pickled UDF; still row-by-row (not vectorized)

### Required versions
PyArrow ≥ **4.0.0** · pandas ≥ **1.0.5** · Python ≥ 3.8

### Limits
- Bounded window + grouped-aggregate Pandas UDF → **not supported** (unbounded only)
- `applyInPandas` and `cogroup().applyInPandas` load full group into memory → OOM on skew
- `maxRecordsPerBatch` config does **not** apply to `applyInPandas`

## Topic B — New built-in functions (3.3 → 3.5)

### Array (since 3.3+)
| Function | Since | Purpose |
|---|---|---|
| `array_size(col)` | 3.3 | Array length |
| `try_element_at(col, i)` | 3.3 | Safe access (null on out-of-bounds) |
| `array_append(col, x)` | 3.4 | Append |
| `array_insert(col, p, x)` | 3.4 | Insert at position |
| `array_compact(col)` | 3.4 | Remove nulls |
| `array_sort(col, cmp)` | 3.4 | Sort with custom comparator |
| `array_prepend(col, x)` | 3.5 | Prepend |
| `array_agg(col)` | 3.3 | ANSI alias of `collect_list` |

### String (since 3.3)
| Function | Since | Purpose |
|---|---|---|
| `contains(str, sub)` | 3.3 | Case-sensitive substring (function form) |
| `startswith` / `endswith` | 3.3 | Prefix / suffix (function form) |
| `ilike(str, pattern)` | 3.3 | Case-insensitive LIKE |
| `to_number(str, format)` | 3.3 | Parse with format |
| `split_part(s, d, i)` | 3.4 | i-th piece |
| `regexp_count` / `regexp_substr` | 3.4 | Regex match count / extract |
| `mask(col, ...)` | 3.4 | Data masking |

### Date/time (since 3.3)
| Function | Since | Purpose |
|---|---|---|
| `timestampadd(unit, n, ts)` | 3.3 | Add interval |
| `timestampdiff(unit, a, b)` | 3.3 | Difference |
| `convert_timezone(from, to, ts)` | 3.3 | Timezone conversion |
| `make_date(y, m, d)` | 3.3 | Construct date |

### Aggregate (since 3.3)
| Function | Since | Purpose |
|---|---|---|
| `max_by` / `min_by` | 3.3 | Value of col where other is max/min |
| `array_agg` | 3.3 | ANSI collect_list |
| `histogram_numeric` | 3.3 | Numeric histogram |
| `median(col)` | 3.4 | Median |
| `mode(col)` | 3.4 | Mode |
| `any_value(col)` | 3.4 | Any non-null |
| `percentile_cont` / `percentile_disc` | 3.4 | ANSI percentiles |

### Misc
| Function | Since | Purpose |
|---|---|---|
| `map_contains_key(map, key)` | 3.3 | Map key check |
| `equal_null(a, b)` | 3.4 | Null-safe equality (SQL `<=>`) |
| `unpivot` / `melt` | 3.4 | Inverse of pivot |
| `DataFrame.offset(n)` | 3.5 | Skip first N rows |
| `assertDataFrameEqual(a, e)` | 3.5 | Test utility |

## Topic C — AQE delta vs 3.0

### Big-picture
| Aspect | Spark 3.0 (book) | Spark 3.5 (current) |
|---|---|---|
| `spark.sql.adaptive.enabled` default | **false** (opt-in) | **true** (since 3.2 — SPARK-33679) |
| Join-strategy switches at runtime | SMJ → BHJ | + **SMJ → ShuffledHashJoin** (3.2) |
| DPP × AQE | separate | fully compatible (3.2) |

### New AQE configs (3.1 → 3.3)

**Coalesce**
| Config | Default | Since |
|---|---|---|
| `…coalescePartitions.parallelismFirst` | **true** ⚠ ignores advisory size! | 3.2 |
| `…coalescePartitions.minPartitionSize` | 1 MB | 3.2 |

**Skew**
| Config | Default | Since |
|---|---|---|
| `…forceOptimizeSkewedJoin` | false | 3.3 |
| `…rebalancePartitionsSmallPartitionFactor` | 0.2 | 3.3 |
| `…optimizeSkewsInRebalancePartitions.enabled` | true | 3.2 |

**Join expansion**
| Config | Default | Since |
|---|---|---|
| `…maxShuffledHashJoinLocalMapThreshold` | 0 (disabled) | 3.2 |
| `…autoBroadcastJoinThreshold` (AQE-specific) | (fallback) | 3.2 |

**Optimizer control**
| Config | Default | Since |
|---|---|---|
| `…optimizer.excludedRules` | (none) | 3.1 |
| `…customCostEvaluatorClass` | `SimpleCostEvaluator` | 3.2 |

### Gotchas
- `parallelismFirst=true` (3.2 default) silently **ignores** `advisoryPartitionSizeInBytes` → partition size is best-effort. Set `false` to honor it.
- Upgrading 3.0/3.1 → 3.2+ silently enables AQE. Regression suspect? `spark.sql.adaptive.enabled=false` is the escape hatch.
- `advisoryPartitionSizeInBytes` (64 MB) must be ≤ `skewJoin.skewedPartitionThresholdInBytes` (256 MB).

### Cross-references
- **AQE 3.0 baseline + Spark UI signals** → `apache-spark/chapters/ch07-tuning.md`
- **Original AQE narrative** → `apache-spark/chapters/ch12-epilogue-spark-3.md`

## ⚠ Post-3.5 (NOT in exam scope)
- Anything labeled Spark 4.x in this skill is out of scope. The 3.5 surface is the canonical exam target.
