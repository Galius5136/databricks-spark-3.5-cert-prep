# Chapter 2: New Built-in Functions (Spark 3.3 → 3.5)

> **Scope**: User-facing PySpark DataFrame functions added in **Spark 3.3, 3.4, 3.5** that are exam-relevant for **Sec 3** (Developing DataFrame/Dataset API applications). Filtered from official release notes; max ~25 most useful entries.
>
> **Exclusions**: try_* safe-conversion family (too specialized), `aes_*` (crypto), `bitmap_*`, `luhn_check`, trig completeness (`sec`/`csc`/`cot`), `regr_*` (regression intermediates), `url_*`, administrative/DDL changes. See the gap-source file for the full enumerated lists if you want them.

## How to call

All functions below are accessible from PySpark via:
```python
from pyspark.sql import functions as F
df.withColumn("new", F.<function_name>(...))
```
or in Spark SQL directly. Each row in the tables below lists `function | scope | purpose`.

## Spark 3.5 additions

| Function | Scope | Purpose |
|---|---|---|
| `array_compact(col)` | array | Remove `null` values from an array |
| `array_prepend(col, x)` | array | Add element to the beginning |
| `array_insert(col, pos, x)` | array | Insert at position (3.5 validates non-zero index) |
| `DataFrame.offset(n)` | misc | Skip first N rows (complements `limit`) |
| `assertDataFrameEqual(actual, expected)` | testing | DataFrame equality test utility for unit tests |

## Spark 3.4 additions

| Function | Scope | Purpose |
|---|---|---|
| `array_append(col, x)` | array | Append element to array |
| `array_insert(col, pos, x)` | array | First introduced in 3.4 |
| `array_compact(col)` | array | First introduced in 3.4 |
| `array_sort(col, comparator)` | array | Sort with custom comparator function |
| `split_part(str, delim, idx)` | string | Extract idx-th piece after splitting |
| `regexp_count(str, pattern)` | string | Count regex matches |
| `regexp_substr(str, pattern)` | string | Extract first regex match |
| `unpivot(...)` / `melt(...)` | misc | Inverse of `pivot` |
| `percentile_disc(col, pct)` | aggregate | Discrete percentile |
| `percentile_cont(col, pct)` | aggregate | Continuous percentile (window) |
| `any_value(col)` | aggregate | Return any non-null value |
| `median(col)` | aggregate | Median aggregate |
| `mode(col)` | aggregate | Most frequent value |
| `equal_null(a, b)` | misc | Null-safe equality (SQL `<=>`) |
| `mask(col, ...)` | string | Data masking |

## Spark 3.3 additions

| Function | Scope | Purpose |
|---|---|---|
| `array_size(col)` | array | Array length (alias semantics for `size`) |
| `try_element_at(col, idx)` | array | Safe element access — `null` on out-of-bounds |
| `map_contains_key(map, key)` | map | Check if map contains key |
| `array_agg(col)` | aggregate | ANSI-standard alias of `collect_list` |
| `max_by(col, ord)` / `min_by(col, ord)` | aggregate | Value of `col` where `ord` is max/min |
| `histogram_numeric(col, n)` | aggregate | Numeric histogram |
| `contains(str, sub)` | string | Case-sensitive substring check |
| `startswith(str, sub)` | string | String prefix check |
| `endswith(str, sub)` | string | String suffix check |
| `ilike(str, pattern)` | string | Case-insensitive LIKE |
| `to_number(str, format)` | string | Parse string as number with format |
| `timestampadd(unit, n, ts)` | date/time | Add interval to timestamp |
| `timestampdiff(unit, a, b)` | date/time | Difference between timestamps |
| `convert_timezone(from_tz, to_tz, ts)` | date/time | Timezone conversion |
| `make_date(y, m, d)` | date/time | Construct date from y/m/d |

## Cross-reference notes

- `array_append`, `array_insert`, `array_compact` first appear in **3.4** and are refined in 3.5 (e.g., `array_insert` validates non-zero index in 3.5).
- `percentile_disc` / `percentile_cont` are ANSI-standard. Useful where the existing `percentile_approx` isn't precise enough.
- `array_agg`, `max_by`, `min_by` are ANSI-standard aliases for older Spark-specific operations.
- `contains` / `startswith` / `endswith` cover the typical pandas / SQL string-predicate triad; before 3.3 you needed regex or string-position tricks.
- `timestampadd` / `timestampdiff` / `convert_timezone` are date-arithmetic primitives that simplify many windowed/event-time pipelines.

## Quick exam tips (Sec 3)

- If a question shows `array_append`, `array_insert`, or `array_compact`, it's testing **3.4+** content.
- `contains` / `startswith` / `endswith` as PySpark functions (not Column methods) are **3.3+**. Don't confuse with Column-method versions which have existed longer.
- `mode` / `median` as standalone aggregate functions are **3.4+**.
- `assertDataFrameEqual` is a **testing utility** added in **3.5** — useful if any question asks about PySpark unit testing.

## ⚠ Post-3.5 (NOT in exam scope)

- Functions added in Spark 4.0+ (e.g., new collation utilities, additional ANSI functions). Do NOT memorize for the 3.5 exam.

## Sources used (filtered)
- https://spark.apache.org/releases/spark-release-3-5-0.html
- https://spark.apache.org/releases/spark-release-3-4-0.html
- https://spark.apache.org/releases/spark-release-3-3-0.html
- https://spark.apache.org/docs/3.5.7/sql-ref-functions-builtin.html (master reference, version markers extracted via release-note cross-reference)

Content synthesized from the URLs in the Sources list above.
