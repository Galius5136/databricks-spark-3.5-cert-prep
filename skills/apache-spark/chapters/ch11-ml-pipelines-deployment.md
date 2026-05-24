# Chapter 11: Managing, Deploying, and Scaling ML Pipelines with Apache Spark

## Core Idea
Once you've trained a model, **operationalizing** it has its own discipline: track experiments (MLflow), choose a deployment pattern (batch / streaming / real-time), and decide whether to scale **single-node Python ML** with Spark or do the training distributed. **Pandas UDFs** are the bridge for distributing scikit-learn-style models across Spark.

> **Exam note**: Not on the Databricks Associate Developer exam syllabus. Skim for context if you're going into MLOps work.

## Frameworks Introduced

- **MLflow**: open-source platform with four components — **Tracking** (log params/metrics/artifacts), **Projects** (packaging), **Models** (universal format), **Registry** (model lifecycle).
- **Deployment Pattern Matrix** (latency vs throughput vs cost):
  - **Batch**: high throughput, high latency (hours/days), cheapest
  - **Streaming**: medium throughput, medium latency (seconds/minutes)
  - **Real-time**: low throughput per request, low latency (ms), highest cost

## Key Concepts

- **MLflow Tracking**: API-agnostic logging of experiment params, metrics, and artifacts → searchable UI.
- **MLflow Model Format**: standard wrapper around models from any framework (sklearn, spark.ml, PyTorch, TF).
- **MLflow Model Registry**: versioned model store with stage transitions (Staging → Production → Archived).
- **Batch scoring**: load model, transform a DataFrame, write predictions. Most common Spark deployment.
- **Streaming scoring**: same model, applied per micro-batch on a Structured Streaming DataFrame.
- **Real-time scoring**: model behind a REST endpoint; Spark not in the request path (use MLflow's `pyfunc` or specialized serving).
- **Scaling single-node ML with Spark**: use Pandas UDFs / `mapInPandas` to parallelize sklearn / xgboost training and prediction across partitions.

## Reference Tables

### Deployment Pattern Trade-offs

| Pattern | Throughput | Latency | Cost | Example use case |
|---|---|---|---|---|
| **Batch** | high | high (hours-days) | low | Customer churn prediction |
| **Streaming** | medium | medium (sec-min) | medium | Dynamic pricing, recommendations |
| **Real-time** | low (per req) | low (ms) | high | Fraud detection, ad bidding |

## Code Examples

```python
# MLflow tracking with spark.ml
import mlflow
import mlflow.spark

with mlflow.start_run():
    mlflow.log_param("maxDepth", 10)
    mlflow.log_param("numTrees", 100)

    model = pipeline.fit(train)
    predictions = model.transform(test)
    rmse = evaluator.evaluate(predictions)

    mlflow.log_metric("rmse", rmse)
    mlflow.spark.log_model(model, "model")
```

```python
# Batch scoring
model = mlflow.spark.load_model("models:/MyModel/Production")
predictions = model.transform(new_data_df)
predictions.write.parquet("/path/to/preds")
```

```python
# Streaming scoring (Structured Streaming + spark.ml model)
streamingDF = spark.readStream.format("kafka").option(...).load()
scored = model.transform(streamingDF)
(scored.writeStream
       .format("delta")
       .option("checkpointLocation", "/ckpt")
       .start("/path/to/scored"))
```

```python
# Distribute a sklearn model across Spark partitions via Pandas UDF
from pyspark.sql.functions import pandas_udf
import pandas as pd

@pandas_udf("double")
def predict_sklearn(features: pd.Series) -> pd.Series:
    return pd.Series(loaded_sklearn_model.predict(features.tolist()))

scored = df.withColumn("pred", predict_sklearn("features"))
```

## Mental Models

- **"MLflow tracks; Registry promotes"** — Tracking = experiment log; Registry = model lifecycle (Staging/Production/Archived).
- **"Match deployment pattern to latency requirement"** — batch by default, streaming when seconds matter, real-time only when ms matter and cost is acceptable.
- **"Pandas UDFs let sklearn ride Spark"** — distribute single-node frameworks across partitions without rewriting the model.

## Anti-patterns

- **Real-time deployment for non-real-time use case**: pays infrastructure cost for no business benefit. Default to batch.
- **No experiment tracking**: irreproducible models. Use MLflow or equivalent.
- **Training a giant sklearn model on the driver**: doesn't scale. Either use `spark.ml` (distributed) or distribute sklearn via Pandas UDF.
- **Forgetting checkpoint location in streaming scoring**: same Structured Streaming rules apply.

## Key Takeaways

1. **MLflow** = Tracking + Projects + Models + Registry — open-source MLOps foundation.
2. Three deployment patterns: **batch, streaming, real-time** — pick based on latency requirement.
3. **Batch is the default** — highest throughput, lowest cost.
4. Use **Pandas UDFs** to distribute sklearn / xgboost / etc. models across Spark.
5. Streaming scoring is just `model.transform(streamingDF)` inside a Structured Streaming query.

## Connects To
- **Ch 8**: Structured Streaming for streaming scoring
- **Ch 10**: spark.ml models (the artifacts being deployed here)
- **Exam**: not directly tested
