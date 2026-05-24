# Glossary — Pandas API on Spark

> All entries reflect **Spark 3.5.7** unless ⚠️ flagged.
>
> **Out of scope**: Pandas UDF (separate skill), Spark Connect (see skill `spark-connect`).

**`.apply()`** — pandas-on-Spark method to apply a Python function row-wise / element-wise; the recommended replacement for Python `for` loops over a pandas-on-Spark Series. Requires a return type hint. (Ch 1)

**`compute.default_index_cache`** — Storage level for the temporary RDD used by `distributed-sequence` indexing. Default `'MEMORY_AND_DISK_SER'`. (Ch 1)

**`compute.default_index_type`** — Index strategy applied to newly created DataFrames when no index is provided. Default in 3.5: `'distributed-sequence'`. Other values: `'sequence'`, `'distributed'`. (Ch 1)

**`compute.eager_check`** — When True (default), launches Spark jobs for upfront input validation. Affects `Series.dot`, `Series.asof`, `Series.compare`, `*.astype`, statistical functions' `skipna`. (Ch 1)

**`compute.isin_limit`** — Threshold for `Column.isin(list)`. Above this size (default 80), the engine switches to a broadcast join. (Ch 1)

**`compute.max_rows`** — Threshold below which operations take the shortcut (collect to driver and apply pandas API). Default 1000. Set to `None` to disable shortcut. (Ch 1)

**`compute.ops_on_diff_frames`** — When False (default), operations between two different DataFrames raise. When True, they're allowed but trigger an implicit (expensive) join. (Ch 1)

**`compute.ordered_head`** — When True, `head()` applies natural ordering first (deterministic but slower). Default False. (Ch 1)

**`compute.shortcut_limit`** — Number of rows used to infer schema for shortcut decisions. Default 1000. (Ch 1)

**`display.max_rows`** — Number of rows shown by repr/output. Default 1000. (Ch 1)

**`distributed` index** — Indeterministic monotonically-increasing IDs from `monotonically_increasing_id()`. Fastest. Cannot safely be combined with `ops_on_diff_frames=True`. (Ch 1)

**`distributed-sequence` index** — Globally sequential index computed via zip-with-index in a distributed way. Default in Spark 3.5. (Ch 1)

**`from_pandas()`** — Module-level function (`ps.from_pandas(pdf)`) to convert a pandas DataFrame to a pandas-on-Spark DataFrame. (Ch 1)

**`get_option()` / `set_option()` / `reset_option()` / `option_context()`** — Four ways to interact with the `pyspark.pandas` options system. (Ch 1)

**Koalas** — The original open-source standalone library (Databricks) implementing pandas API on Spark. Merged into PySpark for Spark 3.2 as `pyspark.pandas` via SPIP under Project Zen. (Ch 1)

**`.pandas_api()`** — PySpark DataFrame method to convert to pandas-on-Spark. Accepts `index_col=` to preserve a column as the index. (Ch 1)

**Project Zen** — Spark community initiative for PySpark UX improvements. SPIP for "Support pandas API layer on PySpark" landed under this banner in Spark 3.2. (Ch 1)

**`ps` alias** — Conventional import alias: `import pyspark.pandas as ps`. (Ch 1)

**`pyspark.pandas`** — The module name. The pandas-API-on-Spark surface. Shipped with PySpark since Spark 3.2. (Ch 1)

**`'sequence'` index** — Sequential index using PySpark's `row_number().over(Window.orderBy(monotonically_increasing_id()))`. Pulls all data to a single partition. Avoid for large datasets. (Ch 1)

**Shortcut (execution)** — When the DataFrame fits within `compute.max_rows`, pandas-on-Spark may collect to driver and execute via real pandas for speed. Controlled by `compute.max_rows` and `compute.shortcut_limit`. (Ch 1)

**`.spark.checkpoint()`** — Pandas-on-Spark method that materializes the DataFrame to the configured checkpoint dir and truncates the lineage. (Ch 1)

**`.spark.explain()`** — Inspect the underlying Spark physical plan from a pandas-on-Spark DataFrame. (Ch 1)

**`.spark.local_checkpoint()`** — Like `checkpoint()` but stores in executor memory (cheaper, no filesystem write). Truncates lineage. (Ch 1)

**`SPIP-34849`** — The Spark Improvement Proposal that integrated Koalas into PySpark. Landed in Spark 3.2 (Sept 2021). (Ch 1)

**`.to_pandas()`** — pandas-on-Spark method to convert to a real pandas DataFrame. ⚠️ Collects all data to the driver. (Ch 1)

**`.to_spark()`** — pandas-on-Spark method to convert to a native PySpark DataFrame. Accepts `index_col=` to keep the index as a column. (Ch 1)

## ⚠ Out of scope for this skill — pointers only

**Pandas UDF (`@pandas_udf`)** — Different API (vectorized Python UDFs via Arrow). Will be covered in a separate skill. NOT covered here.

**Spark Connect** — Orthogonal client-server architecture. `pyspark.pandas` runs on top of it transparently. See skill `spark-connect`.
