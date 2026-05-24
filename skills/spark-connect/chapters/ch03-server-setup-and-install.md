# Chapter 3: Installing the Client & Starting the Server

> **Version scope**: Spark 3.5.7. Package versions and commands shown apply to 3.5.x.

## Core Idea
There are two install/setup acts:
1. **Server side** — start the Spark Connect server inside an Apache Spark 3.4+ distribution.
2. **Client side** — install just the thin client (`pyspark[connect]` for Python, two sbt deps for Scala).

## Server-side setup

### 1. Download Spark 3.4+ (3.5.7 used in examples below)

Get from `https://spark.apache.org/downloads.html`. Pick "Pre-built for Apache Hadoop 3.3 and later".

```bash
tar -xvf spark-3.5.7-bin-hadoop3.tgz
cd spark-3.5.7-bin-hadoop3
```

### 2. Start the Spark Connect server

```bash
./sbin/start-connect-server.sh --packages org.apache.spark:spark-connect_2.12:3.5.7
```

Key points:
- Script name: `start-connect-server.sh` (lives in `$SPARK_HOME/sbin/`).
- The `--packages` argument **pulls the Spark Connect server bundle**; the Spark version in the package coordinate **must match** the Spark distribution version. `spark-connect_2.12:3.5.7` for Spark 3.5.7 on Scala 2.12.
- **Default listening port**: **15002**.
- Stop with `./sbin/stop-connect-server.sh`.

### 3. Verify the server is up
Connect from any client (see Ch 4) and look for: `Client connected to the Spark Connect server at <host>`.

## Client-side setup — Python

### Install
```bash
pip install "pyspark[connect]==3.5.7"
```

Or in `setup.py`:
```python
install_requires=[
    "pyspark[connect]==3.5.7",
]
```

### What this pulls in (Spark 3.5.6 / 3.5.7 dependency manifest)
| Package | Version range | Why |
|---|---|---|
| `grpcio` | `>=1.48,<1.57` | Transport |
| `grpcio-status` | `>=1.48,<1.57` | Status reporting |
| `googleapis-common-protos` | `==1.56.4` | Protobuf common types |
| `pyarrow` | `>=4.0.0,<13.0.0` | Arrow row-batch deserialization |
| `pandas` | `>=1.0.5` | DataFrame interop |
| `py4j` | `>=0.10.9.7` | (transitive; not used by Connect path but ships with pyspark) |

**Python**: requires **3.8 or above**.

### `pyspark[connect]` vs full `pyspark`
The full `pip install pyspark` includes the JVM Spark distribution and Py4J bridge — heavy.
`pip install pyspark[connect]` adds **only** the extra deps needed to talk to a remote Spark Connect server.
> Caveat: as of 3.5.7 there is **no separate "client-only" wheel** distinct from PySpark itself; the `[connect]` extras still install on top of the `pyspark` package. Treat it as "PySpark + Connect-required libraries pinned to compatible versions."

## Client-side setup — Scala

### sbt
```scala
libraryDependencies += "org.apache.spark" %% "spark-sql-api" % "3.5.7"
libraryDependencies += "org.apache.spark" %% "spark-connect-client-jvm" % "3.5.7"
```

### Spark Connect Scala REPL
Use Coursier (`cs`):
```bash
cs install --contrib spark-connect-repl
spark-connect-repl
```

## Java version requirement (server *and* JVM client)

PySpark requires **Java 8** (≥8u371), **11**, or **17**, with `JAVA_HOME` set. On JDK 11 you may need `-Dio.netty.tryReflectionSetAccessible=true` for Arrow features.

## Key Takeaways

1. **Server**: `./sbin/start-connect-server.sh --packages org.apache.spark:spark-connect_2.12:<spark-version>` — package version **must match** Spark version.
2. **Default server port**: **15002**.
3. **Python client install**: `pip install "pyspark[connect]==3.5.7"`. Pulls grpcio, pyarrow, pandas, googleapis-common-protos.
4. **Scala client install**: two sbt deps — `spark-sql-api` and `spark-connect-client-jvm`, both at the matching Spark version.
5. Python **3.8+** required; Java 8/11/17.

## Sources used
- https://spark.apache.org/docs/3.5.7/spark-connect-overview.html (server start, Scala sbt deps, Python install)
- https://spark.apache.org/docs/3.5.6/api/python/getting_started/install.html (Python dep matrix, Java requirements)
