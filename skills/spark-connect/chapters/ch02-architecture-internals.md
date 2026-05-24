# Chapter 2: Architecture & Wire Protocol Internals

> **Version scope**: Spark 3.5.7 official docs unless ⚠️ flagged.

## Core Idea
Spark Connect's secret sauce is using **unresolved logical plans** as the wire format. The client builds a DataFrame-shaped query, serializes it to **protobuf**, ships it to the server over **gRPC**, and the server treats the incoming plan exactly as if it had been parsed from SQL on the driver. Results stream back as **Apache Arrow** batches.

## The 6-step request lifecycle

1. Client code constructs a DataFrame: `spark.read.csv(...).filter(...).groupBy(...).count()`.
2. PySpark/Scala Spark Connect client **translates the DataFrame operations into an unresolved logical plan** (no schema resolution, no optimization yet).
3. Plan is **encoded with protocol buffers**.
4. Sent to the Spark Connect endpoint on the server via **gRPC** (HTTP/2 transport).
5. Server's Spark Connect endpoint **converts the unresolved plan into Spark's internal logical plan operators** — same data structures the SQL parser produces. From here, Catalyst + Tungsten run the *normal* Spark execution path.
6. Results stream back to the client as **Apache Arrow**-encoded row batches over gRPC.

## Why "unresolved logical plan" matters

- Resolution requires the **Catalog** (table names, schemas, UDFs). Only the server has that authoritative view, so the client deliberately ships an unresolved plan.
- "Unresolved" is *the* abstraction that lets the protocol be **language-agnostic**: a Go client building the same plan with the same protobuf shape produces the same result as a Python client.
- This is also why **multiple language clients can coexist** without each having to re-implement Catalyst.

## Why protobuf + gRPC

- **Protobuf** = compact binary encoding, schema-versioned. Lets the protocol evolve (new fields, deprecated fields) without breaking older clients.
- **gRPC over HTTP/2** = bidirectional streaming, multiplexing, standard auth-proxy compatibility, mature client libraries in every major language. No need for Spark to invent a transport.

## Why Arrow on the return path

- **Apache Arrow** is a columnar in-memory format with zero-copy reads. Streaming Arrow batches back means the client can hand them straight to pandas / Polars / NumPy without per-row deserialization.
- Same Arrow path PySpark already used for `toPandas()` and Pandas UDFs — Spark Connect reuses it.

## What "decoupled" buys you (architecturally)

| Concern | Monolithic driver (pre-3.4) | Spark Connect (3.4+) |
|---|---|---|
| Client process | Inside driver JVM | Separate process (any language) |
| OOM in user code | Crashes the driver → all users | Crashes only the client process |
| Upgrade driver | All clients must redeploy in lockstep | Independent (RPC backwards compat) |
| Client dependencies | Must match driver classpath | Live in client process, isolated |
| Debugging the client | Remote JVM debug, security hassle | Native IDE debugger on the client |
| Add a new language | Write a JVM bridge | Implement the protobuf protocol |

## Authentication — important caveat

Spark Connect itself **has no built-in authentication**. It assumes you'll terminate auth at an HTTP/2-aware proxy in front of the gRPC endpoint (the standard pattern for gRPC services). The connection URL **does** carry an optional `token=` parameter (`sc://host:port/;token=ABCDEFG`) but the server-side interpretation of that token is whatever your proxy enforces.

## Out-of-scope architecture changes (do not study for the 3.5 exam)

- ⚠️ **Spark 4.0** introduced `spark.api.mode=connect` to let a classic Spark submit *automatically* route through Connect. **Not in 3.5 — do not memorize.**
- ⚠️ **Spark 4.0** added `spark.remote=local[*]` / `local-cluster[*]` for spinning up a local Connect server for testing. **Not in 3.5.**
- ⚠️ **Spark 4.0+** community/official clients in Go, Rust, Swift live in separate repos (`apache/spark-connect-go`, etc.). **Not in 3.5.**

## Key Takeaways

1. Wire protocol = **unresolved logical plans, protobuf-encoded, gRPC-transported**.
2. Results return as **Apache Arrow** row batches over the same gRPC stream.
3. The server reuses **all of Spark's normal execution** (Catalyst, Tungsten, scheduler) — Spark Connect adds *only* the front door.
4. **No built-in auth**; rely on an HTTP/2 proxy. Token can ride in the URL.
5. Backwards compatibility comes from **protobuf's evolution rules** + a stable RPC contract.

## Sources used
- https://spark.apache.org/docs/3.5.7/spark-connect-overview.html
- https://www.databricks.com/blog/2022/07/07/introducing-spark-connect-the-power-of-apache-spark-everywhere.html (architectural-shift section)
