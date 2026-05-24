# Patterns — Spark Connect Techniques

> Spark 3.5.7 patterns. Post-3.5 patterns are flagged ⚠️.

## Start a local Spark Connect server (development)

**When**: Local dev/test against a freshly downloaded Spark 3.5.7 distribution.
**How**:
```bash
# 1. Download + extract
tar -xvf spark-3.5.7-bin-hadoop3.tgz
cd spark-3.5.7-bin-hadoop3

# 2. Start server (Scala 2.12, Spark 3.5.7)
./sbin/start-connect-server.sh \
  --packages org.apache.spark:spark-connect_2.12:3.5.7

# 3. Stop when done
./sbin/stop-connect-server.sh
```
**Trade-offs**: Single-host server. Default port 15002 must be free. The `--packages` coordinate version **must** match your Spark distribution.

---

## Zero-code-change migration of an existing PySpark script

**When**: You have a PySpark batch job that uses DataFrame API only (no RDD, no SparkContext) and want to redirect it to a remote Connect server.
**How**:
```bash
# Old: ran locally with embedded driver
# New: same script, just point at a remote server
export SPARK_REMOTE="sc://my-connect-server:15002"
python my_existing_job.py
```
**Trade-offs**: Works **only** if the script avoids `RDD` and `SparkContext`. The session class changes from `pyspark.sql.session.SparkSession` to `pyspark.sql.connect.session.SparkSession`, but the DataFrame API surface is identical.

---

## Programmatic `SparkSession.builder.remote(...)` for a standalone app

**When**: A Python (or Scala) application that should always connect to a specific remote endpoint.
**How** (Python):
```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .remote("sc://my-host.example.com:15002")
         .appName("ProdJob")
         .getOrCreate())

df = spark.read.parquet("/data/events")
df.groupBy("country").count().show()

spark.stop()
```
**How** (Scala):
```scala
import org.apache.spark.sql.SparkSession

val spark = SparkSession.builder
  .remote("sc://my-host.example.com:15002")
  .build()
```
**Trade-offs**: Endpoint is baked into the code. For environment promotion (dev → staging → prod), prefer the `SPARK_REMOTE` env var pattern.

---

## Authenticated connection through a proxy

**When**: Production deployment where Spark Connect sits behind an HTTP/2 auth proxy (Envoy, nginx, custom).
**How**:
```bash
export SPARK_REMOTE="sc://api.example.com:443/;token=<JWT_OR_OPAQUE_TOKEN>"
python my_job.py
```
Or programmatic:
```python
spark = SparkSession.builder.remote("sc://api.example.com:443/;token=ABC").getOrCreate()
```
**Trade-offs**: Spark Connect has **no built-in auth**. The token is forwarded but **only** as opaque metadata — your proxy must validate it. Use TLS termination at the proxy.

---

## Scala UDF in a standalone Connect application

**When**: You need a Scala UDF from a non-REPL Scala app over Spark Connect.
**How**:
```scala
import org.apache.spark.sql.connect.client.REPLClassDirMonitor

// Tell the client which directory holds compiled classes to ship to the server
val classFinder = new REPLClassDirMonitor("/abs/path/to/build/classes")
spark.registerClassFinder(classFinder)

// Ship any JAR deps the UDFs need
spark.addArtifact("/abs/path/to/my-deps.jar")

// Now register and use the UDF as normal
import org.apache.spark.sql.functions.udf
val myUdf = udf((s: String) => s.length)
df.withColumn("len", myUdf($"name")).show()
```
**Trade-offs**: Only needed in standalone apps. The Connect REPL handles this automatically.

---

## Verify which session class you got (Python)

**When**: Debugging "is this code talking to Spark Connect or classic?"
**How**:
```python
type(spark)
# Connect:  <class 'pyspark.sql.connect.session.SparkSession'>
# Classic:  <class 'pyspark.sql.session.SparkSession'>
```
**Trade-offs**: Cheap sanity check. Useful when introspection/test code is shared across deployment modes.

---

## Pinning client and server versions in setup.py

**When**: Distributing a Python package whose users will run a Connect client.
**How**:
```python
# setup.py
from setuptools import setup

setup(
    name="my_spark_app",
    install_requires=[
        "pyspark[connect]==3.5.7",   # exact match with the server's Spark version
    ],
)
```
**Trade-offs**: Pin to the **same version** as the server. Cross-version (e.g., 3.5.6 client / 3.5.7 server) should still work due to RPC backwards compatibility, but exact pinning avoids surprises.

---

## ⚠ Anti-patterns to avoid

- **Using `RDD` or `SparkContext` over Connect**: doesn't work. Rewrite to DataFrame API.
- **Forgetting to match the `--packages` Scala version** to your Spark distribution's bundled Scala version (`_2.12` vs `_2.13`). Mismatch = startup failure.
- **Putting credentials in code instead of `SPARK_REMOTE`**: ship config as env vars / secrets.
- **Relying on Spark Connect's auth**: it has none. Always front it with a proxy.
- **⚠️ Memorizing `spark.api.mode=connect` for the 3.5 exam**: that's a Spark 4.0+ feature. Out of scope.

## Sources used
- https://spark.apache.org/docs/3.5.7/spark-connect-overview.html
- https://spark.apache.org/docs/3.5.6/api/python/getting_started/install.html
