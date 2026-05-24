# Cheatsheet — Spark Connect (Sec 6 exam, Spark 3.5)

> Single-page reference. Scope: **Spark 3.4 introduction → Spark 3.5 maturation**. Anything ⚠️ Spark 4.x is out of scope.

## What it is
**Spark Connect** = decoupled **client-server** architecture for Apache Spark. Client and driver run in **separate processes**. Introduced in **Spark 3.4**, Scala client matured in **Spark 3.5**.

## Wire protocol (memorize)
- **Unresolved logical plans** as the protocol
- Encoded with **Protocol Buffers**
- Transported over **gRPC** (HTTP/2)
- Results returned as **Apache Arrow** row batches

## 4 benefits (exam objective 1)
1. **Stability** — bad client can't crash the driver
2. **Upgradability** — upgrade driver independently of clients
3. **Debuggability** — attach IDE debugger to the client process
4. **Multi-language** — language-agnostic protocol (Python 3.4+, full Scala 3.5+)

## Connection URL
```
sc://<host>[:<port>][/;token=<token>]
```
**Default port: 15002**. Examples:
- `sc://localhost`
- `sc://api.example.com:443/;token=ABC`

## 3 ways to connect (memorize all 3)

| # | Method | Example |
|---|---|---|
| 1 | **`SPARK_REMOTE` env var** | `export SPARK_REMOTE="sc://localhost"; ./bin/pyspark` |
| 2 | **CLI flag** | `./bin/pyspark --remote "sc://localhost"` |
| 3 | **`SparkSession.builder.remote(...)`** | `SparkSession.builder.remote("sc://host:15002").getOrCreate()` |

## Server start
```bash
./sbin/start-connect-server.sh \
  --packages org.apache.spark:spark-connect_2.12:3.5.7
```
Stop: `./sbin/stop-connect-server.sh`. Default port **15002**.

## Client install

**Python**:
```bash
pip install "pyspark[connect]==3.5.7"
```
Pulls: `grpcio`, `grpcio-status`, `googleapis-common-protos==1.56.4`, `pyarrow`, `pandas`.
Requires **Python 3.8+** and **Java 8/11/17**.

**Scala (sbt)**:
```scala
libraryDependencies += "org.apache.spark" %% "spark-sql-api" % "3.5.7"
libraryDependencies += "org.apache.spark" %% "spark-connect-client-jvm" % "3.5.7"
```

## API support matrix (Spark 3.5)

| Surface | PySpark | Scala |
|---|---|---|
| DataFrame | ✅ (3.4) | ✅ (3.5) |
| Functions | ✅ | ✅ |
| Column | ✅ | ✅ |
| Dataset (typed) | n/a | ✅ (3.5) |
| Catalog | ✅ | ✅ (3.5) |
| KeyValueGroupedDataset | n/a | ✅ (3.5) |
| Streaming (DataStreamReader/Writer/Query/Listener) | partial | ✅ majority (3.5) |
| UDFs | ✅ | ✅ in shell; standalone needs `ClassFinder` |
| **RDD** | ❌ | ❌ |
| **SparkContext** | ❌ | ❌ |

API reference labels supported APIs with **"Supports Spark Connect"**.

## Migration from classic PySpark

Only the **SparkSession line** changes:
```python
# Classic
spark = SparkSession.builder.master("local[*]").appName("X").getOrCreate()
# Connect
spark = SparkSession.builder.remote("sc://host:15002").appName("X").getOrCreate()
```
Rest of the code = identical (as long as no RDD / SparkContext).

## Session class (Python introspection)
- Classic: `pyspark.sql.session.SparkSession`
- Connect: **`pyspark.sql.connect.session.SparkSession`**

## Auth
- **No built-in auth** in Spark Connect. Use an HTTP/2 proxy.
- Optional `;token=...` in URL is forwarded as opaque metadata to the proxy.

## Exam Sec 6 — both objectives

1. **"Describe the features of Spark Connect"**
   → Decoupled client/server, language-agnostic protocol (unresolved plans / protobuf / gRPC / Arrow), 4 benefits (stability/upgradability/debuggability/multi-language), supports PySpark + Scala (3.5).

2. **"Describe the different deployment mode types (Client, Cluster, Local)"**
   → This is the **classic Spark deployment-modes question** (Local / Standalone / YARN client / YARN cluster / Kubernetes) — covered in the `apache-spark` skill, Ch 1. Spark Connect is **orthogonal** to deployment modes: the Connect server itself runs in any deployment mode you like; from the client's perspective you just point `sc://...` at it.

## ⚠ Post-3.5 traps (do NOT memorize for this exam)
- `spark.api.mode=connect` config (4.0+)
- `spark.remote=local[*]` shortcut (4.0+)
- Go / Rust / Swift official clients (4.0+)
- Spark Connect as default execution mode (4.0+)
- `pyspark.sql.connect.session.SparkSession.builder.remote()` may behave slightly differently in 4.x — assume 3.5 docs as authoritative for the exam.
