# Chapter 4: Client Connection — Three Methods + URL Format

> **Version scope**: Spark 3.5.7 official docs. All three methods below are **in scope**.

## Core Idea
There are **three** equivalent ways to point a Spark Connect client at a server. Pick whichever fits the deployment: env var (zero code change), CLI flag (interactive shells), or programmatic `SparkSession.builder.remote("sc://...")`.

## Connection URL format

```
sc://<host>[:<port>][/;<key>=<value>[;<key>=<value>]...]
```

- Scheme is always **`sc://`** (Spark Connect).
- Default port: **15002**.
- Optional `token=<value>` parameter for auth (forwarded to any HTTP/2 proxy in front).

Examples:
- `sc://localhost`
- `sc://localhost:15002`
- `sc://myhost.com:443/;token=ABCDEFG`

## Method 1 — `SPARK_REMOTE` environment variable

**Best for**: zero-code-change reuse of existing PySpark code, switching environments without redeploying.

```bash
export SPARK_REMOTE="sc://localhost"
./bin/pyspark
```

Inline form:
```bash
SPARK_REMOTE="sc://myhost.com:443/;token=ABCDEFG" spark-connect-repl
```

When set, the PySpark shell starts up and prints:
```
Client connected to the Spark Connect server at localhost
```

Inside the shell, the `SparkSession` is auto-created and `type(spark)` returns:
```python
<class 'pyspark.sql.connect.session.SparkSession'>
```

> Note the **distinct class**: classic = `pyspark.sql.session.SparkSession`; Connect = `pyspark.sql.connect.session.SparkSession`. If you grep for the class in introspection code, you'll see them as different types.

## Method 2 — CLI argument on the shell

**Best for**: ad-hoc shell sessions where you don't want a persistent env var.

```bash
./bin/pyspark --remote "sc://localhost"
```

For the Scala REPL (via Coursier `cs install --contrib spark-connect-repl`):
```bash
spark-connect-repl --host myhost.com --port 443 --token ABCDEFG
```

## Method 3 — Programmatic `SparkSession.builder.remote(...)`

**Best for**: standalone applications that bake the endpoint into config.

### Python
```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .remote("sc://localhost")
         .appName("SimpleApp")
         .getOrCreate())
```

### Scala
```scala
import org.apache.spark.sql.SparkSession

val spark = SparkSession.builder
  .remote("sc://localhost:443/;token=ABCDEFG")
  .build()
```

## Full PySpark standalone-application example (verbatim from 3.5.7 docs)

```python
"""SimpleApp.py"""
from pyspark.sql import SparkSession

logFile = "YOUR_SPARK_HOME/README.md"
spark = (SparkSession.builder
         .remote("sc://localhost")
         .appName("SimpleApp")
         .getOrCreate())

logData = spark.read.text(logFile).cache()

numAs = logData.filter(logData.value.contains('a')).count()
numBs = logData.filter(logData.value.contains('b')).count()

print("Lines with a: %i, lines with b: %i" % (numAs, numBs))

spark.stop()
```

Run with: `python SimpleApp.py`. Note the code body *after* `SparkSession` creation is **identical** to classic PySpark — that's the migration story.

## Migration from classic PySpark → Spark Connect

Only the **`SparkSession` creation line** changes:

| Classic | Spark Connect |
|---|---|
| `SparkSession.builder.master("local[*]").appName(...).getOrCreate()` | `SparkSession.builder.remote("sc://host:15002").appName(...).getOrCreate()` |

Everything else (DataFrame ops, SQL, functions, schema) is byte-for-byte the same — **provided you weren't using RDDs or `SparkContext`** (see Ch 5).

## Method comparison

| Method | Code change? | Best for |
|---|---|---|
| `SPARK_REMOTE` env var | **No** | Reusing existing scripts across envs |
| `--remote` CLI flag | No (shell) | Interactive shells |
| `.builder.remote("sc://...")` | Yes (one line) | Standalone apps |

## Scala-only: UDF artifact upload

Scala Connect clients can use UDFs in the REPL by default. **In standalone Scala applications**, you must register a `ClassFinder` so the client uploads compiled class files to the server, plus upload any JAR dependencies via `SparkSession#AddArtifact`:

```scala
import org.apache.spark.sql.connect.client.REPLClassDirMonitor

val classFinder = new REPLClassDirMonitor("<ABSOLUTE_PATH_TO_BUILD_OUTPUT_DIR>")
spark.registerClassFinder(classFinder)

spark.addArtifact("<ABSOLUTE_PATH_TO_JAR_DEP>")
```

(Python UDFs over Connect don't need an explicit upload step — the client serializes them automatically.)

## ⚠ Out-of-scope: post-3.5 connection patterns

- ⚠️ **`spark.api.mode=connect`** (Spark 4.0+) — alternative to `.remote()` that lets `spark-submit --master <classic-url>` route through Connect. **Not in 3.5 — do not learn for exam.**
- ⚠️ **`spark.remote=local[*]`** (Spark 4.0+) — local-cluster shortcut. **Not in 3.5.**

## Key Takeaways

1. URL scheme: **`sc://host[:port][/;token=…]`**. Default port **15002**.
2. Three equivalent methods: **`SPARK_REMOTE` env var**, **`--remote` CLI**, **`SparkSession.builder.remote(...)`**.
3. Migration cost: change the **`SparkSession` creation line**, nothing else (as long as you're DataFrame-only).
4. Python's Connect SparkSession is class **`pyspark.sql.connect.session.SparkSession`** — distinct from classic.
5. Scala UDFs in standalone apps need **`registerClassFinder` + `addArtifact`**; in the shell it's automatic.

## Sources used
- https://spark.apache.org/docs/3.5.7/spark-connect-overview.html
- https://www.databricks.com/blog/2023/04/18/spark-connect-available-apache-spark.html (migration story)
