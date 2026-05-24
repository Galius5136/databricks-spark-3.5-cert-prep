# Glossary — Spark Connect

> All entries reflect **Spark 3.5.7** unless ⚠️ flagged as post-3.5.

**Apache Arrow** — Columnar in-memory format used to stream query results from the Spark Connect server back to the client over gRPC. (Ch 2)

**ClassFinder** — Scala-only mechanism (`REPLClassDirMonitor`) that lets a Spark Connect standalone Scala app upload compiled class files for UDFs to the server. Not needed in the REPL. (Ch 4)

**Client (Spark Connect client)** — Thin library running in the user's own process (any language) that builds DataFrame ops, serializes them to protobuf, and sends them over gRPC to the Spark Connect server. Python: `pyspark.sql.connect.session.SparkSession`. (Ch 1, Ch 2)

**Decoupled architecture** — Client and Spark driver run in **separate processes**, communicating over gRPC. Replaces the pre-3.4 monolithic-driver model. (Ch 1)

**Default Spark Connect port** — **15002**. (Ch 3, Ch 4)

**gRPC** — HTTP/2-based RPC framework. Transport for the Spark Connect protocol. Supports authenticating proxies. (Ch 2)

**Monolithic driver (legacy)** — Pre-Spark-3.4 architecture where client code ran inside the driver JVM. Caused stability, upgradability, debuggability, and language-flexibility issues. (Ch 1)

**Protocol Buffers (protobuf)** — Binary encoding for unresolved logical plans on the wire. Schema-versioned, evolves without breaking older clients. (Ch 2)

**`pyspark[connect]`** — Pip extras tag that installs the Spark Connect Python client dependencies: `grpcio>=1.48,<1.57`, `grpcio-status`, `googleapis-common-protos==1.56.4`, `pyarrow>=4.0.0,<13.0.0`, `pandas>=1.0.5`. `pip install "pyspark[connect]==3.5.7"`. (Ch 3)

**`sc://` (Spark Connect URL scheme)** — Connection URL prefix. Format: `sc://host[:port][/;token=...]`. (Ch 4)

**Server (Spark Connect server)** — Endpoint embedded in the Spark driver that receives unresolved logical plans, converts them to Spark's internal logical plan operators, and runs the standard Spark execution pipeline. Started via `./sbin/start-connect-server.sh --packages org.apache.spark:spark-connect_2.12:<version>`. (Ch 3)

**`SPARK_REMOTE`** — Environment variable holding the `sc://...` URL. Lets existing PySpark scripts connect to a Spark Connect server with zero code change. (Ch 4)

**`spark-connect-client-jvm`** — Scala sbt dependency for the JVM client (`org.apache.spark:spark-connect-client-jvm:3.5.7`). Pair with `spark-sql-api`. (Ch 3)

**`spark-connect-repl`** — Scala shell for Spark Connect. Install via Coursier: `cs install --contrib spark-connect-repl`. (Ch 3, Ch 4)

**`spark-connect_2.12`** — Scala-2.12 server bundle Maven coordinate. Pass to `--packages` when starting the server. Version must match the Spark distribution. (Ch 3)

**`SparkSession.builder.remote("sc://...")`** — Programmatic API to create a Spark Connect session. Equivalent to `SPARK_REMOTE` + auto-getOrCreate. (Ch 4)

**`spark-sql-api`** — Scala sbt dependency providing the API types (DataFrame, Column, etc.) for client-side use. Pair with `spark-connect-client-jvm`. (Ch 3)

**`start-connect-server.sh`** — Bash script in `$SPARK_HOME/sbin/` that launches the Spark Connect server. Default port 15002. (Ch 3)

**Stop script** — `./sbin/stop-connect-server.sh`. (Ch 3)

**Token (in URL)** — Optional `;token=...` URL parameter forwarded to any HTTP/2 auth proxy in front of the server. Spark Connect itself does **no** built-in auth. (Ch 2, Ch 4)

**Unresolved logical plan** — DataFrame query expression with no schema or function resolution yet. Used as the **language-agnostic wire format** between client and server. The server's Catalog resolves it into Spark's internal logical plan. (Ch 2)

## ⚠ Post-3.5 terms (NOT in exam scope — for awareness only)

**`spark.api.mode=connect`** — ⚠️ Spark 4.0+ config that routes a classic `spark-submit` through the Connect path.

**`spark.remote=local[*]`** — ⚠️ Spark 4.0+ shortcut for local Connect testing.

**`spark-connect-go` / `spark-connect-rust` / `spark-connect-swift`** — ⚠️ Spark 4.0+ official non-JVM clients. Live in separate Apache repos.
