# Chapter 3: AQE — Delta vs Spark 3.0

> **Scope**: Only the **delta** from the Spark 3.0 AQE baseline (covered in `apache-spark` skill, **ch07-tuning** for the configs/UI signals and **ch12-epilogue-spark-3** for the original 4-phase + AQE narrative). Read those first.
>
> **What this chapter is**: a focused changelog of what's new in AQE for **Spark 3.1 / 3.2 / 3.3** that's relevant for the 3.5 exam (Sec 4).

## The single biggest delta: AQE on by default (Spark 3.2)

**SPARK-33679**: starting **Spark 3.2.0**, `spark.sql.adaptive.enabled` defaults to **`true`**.

In Spark 3.0 (book baseline) AQE was opt-in. From 3.2 onwards, it's already running unless you explicitly disable it.

> Databricks 3.2 blog: *"AQE is enabled by default in this release. In this release, AQE becomes fully compatible with all the existing query optimization techniques (e.g., Dynamic Partition Pruning) to re-optimize the join strategies, skew join and shuffle partition coalescence."*

## New AQE sub-configs (3.1 → 3.3)

### Coalesce partitions refinements (3.2)

| Config | Default | Since | Purpose |
|---|---|---|---|
| `spark.sql.adaptive.coalescePartitions.minPartitionSize` | 1 MB | **3.2** | Minimum post-coalesce partition size |
| `spark.sql.adaptive.coalescePartitions.parallelismFirst` | **true** | **3.2** | When true, ignore `advisoryPartitionSizeInBytes`, honor only `minPartitionSize` — maximizes parallelism (mitigates regressions when AQE got enabled by default) |

### Skew refinements (3.3)

| Config | Default | Since | Purpose |
|---|---|---|---|
| `spark.sql.adaptive.forceOptimizeSkewedJoin` | false | **3.3** | Force skew handling even when it introduces an extra shuffle |
| `spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor` | 0.2 | **3.3** | Merge small fragments back if size < (0.2 × `advisoryPartitionSizeInBytes`) |
| `spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled` | true | 3.2 | Split skewed partitions during rebalance |

### Join-strategy expansion (3.2)

| Config | Default | Since | Purpose |
|---|---|---|---|
| `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold` | 0 (disabled) | **3.2** | If all post-shuffle partitions ≤ this, AQE converts SMJ → **ShuffledHashJoin** (in addition to the pre-existing SMJ→BHJ) |
| `spark.sql.adaptive.autoBroadcastJoinThreshold` | (fallback to static value) | **3.2** | Adaptive-specific broadcast threshold; lets runtime use a different value than the static plan-time threshold |

### Optimizer control (3.1, 3.2)

| Config | Default | Since | Purpose |
|---|---|---|---|
| `spark.sql.adaptive.optimizer.excludedRules` | (none) | **3.1** | Comma-separated AQE rules to disable |
| `spark.sql.adaptive.customCostEvaluatorClass` | `SimpleCostEvaluator` | **3.2** | Pluggable cost evaluator |

### Local Shuffle Reader (already in 3.0 but worth noting)

| Config | Default | Since | Purpose |
|---|---|---|---|
| `spark.sql.adaptive.localShuffleReader.enabled` | true | 3.0 | After SMJ→BHJ runtime conversion, read shuffle outputs **locally** instead of over the network. Already in 3.0 but the book doesn't dwell on the config name — worth memorizing. |

## New AQE features (3.1 → 3.3) summary

| # | Feature | Since | One-line effect |
|---|---|---|---|
| A | **SMJ → ShuffledHashJoin** runtime conversion | 3.2 | Adds a third join-switch option (was just SMJ→BHJ in 3.0). Triggered when all partitions fit in `maxShuffledHashJoinLocalMapThreshold` |
| B | **Force skew optimization** | 3.3 | `forceOptimizeSkewedJoin=true` applies skew splitting even if it costs an extra shuffle |
| C | **Small-partition merging in rebalance** | 3.3 | Avoid micro-task explosion after skew splitting |
| D | **Parallelism-first coalesce** | 3.2 | Default `true` — ignores advisory size to preserve parallelism. Set `false` to honor target partition size. |
| E | **AQE × DPP compatibility** | 3.2 | Spark 3.2 explicitly aligned AQE with Dynamic Partition Pruning |
| F | **Pluggable cost evaluator** | 3.2 | `customCostEvaluatorClass` for custom AQE cost logic |
| G | **Rule exclusion** | 3.1 | `excludedRules` lets you turn off specific AQE rules by name |

## Configuration pitfalls

- **`parallelismFirst=true` (3.2 default) overrides `advisoryPartitionSizeInBytes`**. Many users think they're controlling partition size via `advisory…` and don't realize `parallelismFirst` is silently ignoring it. Set `parallelismFirst=false` to actually honor the advisory size.
- **`advisoryPartitionSizeInBytes` (64 MB) should be ≤ `skewJoin.skewedPartitionThresholdInBytes` (256 MB)** — otherwise skew detection is meaningless.
- **`adaptive.autoBroadcastJoinThreshold`** (when set) **overrides** the global `spark.sql.autoBroadcastJoinThreshold` for AQE-runtime decisions only. Useful if you want a stricter / more permissive runtime BHJ cutoff than the static plan-time one.
- **AQE on by default (3.2+)** means upgrading from 3.0 to 3.2+ silently enables AQE on your workloads — if you saw perf regressions after upgrade, `spark.sql.adaptive.enabled=false` is the (temporary) escape hatch.

## Cross-references

- For AQE fundamentals + Spark UI signals → **see `apache-spark/chapters/ch07-tuning.md`**
- For the original 3.0 AQE narrative + 4-phase Catalyst context → **see `apache-spark/chapters/ch12-epilogue-spark-3.md`**
- This chapter assumes you've read both.

## Exam-ready checklist (Sec 4)

- [ ] Know `spark.sql.adaptive.enabled` defaults to `true` since **3.2** (not 3.0)
- [ ] Know AQE in 3.2+ supports SMJ → BHJ **and** SMJ → ShuffledHashJoin (was only the first in 3.0)
- [ ] Know `coalescePartitions.parallelismFirst=true` (3.2 default) intentionally ignores `advisoryPartitionSizeInBytes` — gotcha question material
- [ ] Know `forceOptimizeSkewedJoin` exists for the "I know there's skew, just deal with it" case (3.3)
- [ ] Know AQE is now compatible with DPP (3.2)
- [ ] Know the local shuffle reader (`localShuffleReader.enabled`) exists — it was in 3.0 but the book doesn't name it explicitly

## ⚠ Post-3.5 (NOT in exam scope)

- AQE refinements added in Spark 4.0+ (e.g., further skew/coalesce heuristics, streaming AQE in 4.0). Out of scope.

## Sources used
- https://spark.apache.org/docs/3.5.7/sql-performance-tuning.html (master config reference)
- https://www.databricks.com/blog/2021/10/19/introducing-apache-spark-3-2.html (SPARK-33679 default-on)

Content synthesized from the URLs in the Sources list above.
