# Chapter 6: Spark SQL and Datasets

## Core Idea
**Datasets are typed DataFrames** — but only in **Scala and Java** (Python/R don't have them). They give you compile-time type safety via case classes / JavaBeans and **encoders** that convert between Spark's off-heap **Tungsten binary format** and JVM objects. The cost: serialization/deserialization (SerDe) overhead when you mix lambdas with DSL.

> **Exam note**: the certification is Python-focused, so Datasets won't be tested directly. But understanding encoders + Tungsten + memory management is foundational.

## Frameworks Introduced

- **Dataset[T]** = typed distributed collection; `DataFrame == Dataset[Row]` in Scala.
- **Encoders**: efficient SerDe between Tungsten binary format and JVM objects. Spark auto-generates for primitives, case classes, JavaBeans.
- **Tungsten Off-Heap Memory**: row data stored outside JVM heap → less GC pressure, compact layout, pointer arithmetic for fast access.

## Key Concepts

- **Case class (Scala) / JavaBean (Java)**: blueprint for the typed object. Field names must match the data source's column names.
- **`.as[T]`**: convert `DataFrame` → `Dataset[T]` (Scala). Requires an encoder.
- **`Encoders.bean(Class)`**: explicit encoder for JavaBeans (Java).
- **SerDe cost**: mixing lambda transformations (`.filter(x => x.field > 0)`) with DSL (`.filter($"field" > 0)`) forces conversion between Tungsten ↔ JVM object on each boundary.
- **Memory eras**:
  - Spark 1.0: RDD-based JVM objects on Java heap → GC pain
  - Spark 1.x: Tungsten v1 — off-heap row format
  - Spark 2.x: Tungsten v2 — whole-stage codegen + vectorized columnar layout + SIMD

## Reference Tables

### When to use what

| | DataFrame | Dataset | RDD |
|---|---|---|---|
| Type safety | runtime | compile-time | compile-time (Scala) |
| Languages | Python, R, Scala, Java | **Scala, Java only** | all |
| Catalyst opt | yes | yes (with DSL) | no |
| Tungsten | yes | yes | no |
| Use case | most data work | strongly-typed JVM apps | low-level / unstructured |

## Code Examples

```scala
// Scala — define case class, read JSON, convert to Dataset
case class Bloggers(id: Int, first: String, last: String,
                    url: String, date: String, hits: Int,
                    campaigns: Array[String])

val bloggersDS = spark.read.format("json")
  .load("../data/bloggers.json")
  .as[Bloggers]

// Functional programming on a Dataset
dsUsage
  .filter(d => d.usage > 900)
  .orderBy(desc("usage"))
  .show(5, false)
```

```java
// Java — JavaBean + explicit Encoder
Encoder<Bloggers> enc = Encoders.bean(Bloggers.class);
Dataset<Bloggers> ds = spark.read.format("json")
                            .load("../bloggers.json")
                            .as(enc);
```

```scala
// INEFFICIENT — alternating lambda/DSL forces repeated SerDe
personDS
  .filter(x => x.birthDate.split("-")(0).toInt > earliestYear)  // lambda
  .filter($"salary" > 80000)                                     // DSL
  .filter(x => x.lastName.startsWith("J"))                       // lambda
  .filter($"firstName".startsWith("D"))                          // DSL
  .count()

// EFFICIENT — pure DSL, no SerDe between filters
personDS
  .filter(year($"birthDate") > earliestYear)
  .filter($"salary" > 80000)
  .filter($"lastName".startsWith("J"))
  .filter($"firstName".startsWith("D"))
  .count()
```

## Mental Models

- **"Dataset = DataFrame + compile-time types"** — but the price is SerDe when you use lambdas.
- **"Encoders are why Datasets are fast"** — they avoid Java's bloated heap objects.
- **"Off-heap Tungsten = escape from GC"** — large datasets no longer hostage to the JVM garbage collector.
- **"In Python, you already have the only option (DataFrame)"** — no choice to make.

## Anti-patterns

- **Mixing lambdas and DSL in a Dataset chain**: each boundary = a SerDe round-trip.
- **Using Datasets in Python**: doesn't exist. Use DataFrame.
- **Forgetting an encoder in Java**: `Dataset<T>` operations need an explicit `Encoders.bean(...)` or primitive encoder.
- **Treating a DataFrame field with dot-notation in Python like a typed object**: Python DataFrames are untyped at compile time.

## Key Takeaways

1. `Dataset[T]` is **Scala/Java only**. Python/R get `DataFrame` only.
2. `DataFrame == Dataset[Row]` in Scala.
3. **Encoders** convert between Tungsten binary format (off-heap) and JVM objects.
4. **Avoid alternating lambdas and DSL** in Dataset chains — SerDe cost adds up.
5. Tungsten v2 (Spark 2.x): off-heap + whole-stage codegen + vectorized columnar + SIMD.
6. For exam prep (Python), this chapter is background; focus on understanding **why** DataFrame ops are fast (encoders + Tungsten).

## Connects To
- **Ch 3**: Catalyst optimizer (encoders feed it)
- **Ch 7**: Tuning — understanding memory management helps with GC config
- **Exam**: indirect — Tungsten/encoders explain DataFrame perf claims
