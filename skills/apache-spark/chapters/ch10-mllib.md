# Chapter 10: Machine Learning with MLlib

## Core Idea
**MLlib = Spark's ML library** built on DataFrames (`spark.ml` package). Models follow the **Transformer / Estimator / Pipeline / Evaluator** pattern, very similar to scikit-learn's API. The DataFrame-based API (`spark.ml`) is the actively developed one; the RDD-based `spark.mllib` is in maintenance only.

> **Exam note**: MLlib is *referenced* in Sec 1 (modules overview) but not deeply tested on the Associate exam. Skim for vocabulary; deep dive only if you have time after the core sections.

## Frameworks Introduced

- **ML Pipeline = Transformers + Estimators**:
  - **Transformer**: takes a DataFrame, adds/transforms columns, returns a DataFrame. Has `.transform()`. Examples: `Tokenizer`, `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, *trained models*.
  - **Estimator**: has `.fit(df)` which produces a Transformer (model). Examples: `LogisticRegression`, `RandomForestClassifier`, `KMeans`.
  - **Pipeline**: sequence of stages (Transformers + Estimators); itself an Estimator.
  - **Evaluator**: scores predictions (e.g., `RegressionEvaluator`, `BinaryClassificationEvaluator`).

## Key Concepts

- **DataFrame-first**: all features in a single **vector column** (use `VectorAssembler` to combine).
- **Splits**: `df.randomSplit([0.8, 0.2], seed=42)` for train/test.
- **Hyperparameter tuning**: `ParamGridBuilder` + `CrossValidator` (k-fold) or `TrainValidationSplit`.
- **Tree-based models** handle categorical variables natively in `spark.ml` (no need to one-hot encode for trees).
- **Persistence**: `model.save(path)` / `Pipeline.load(path)` — serialized as a directory of metadata + parameters.

## Reference Tables

### Common Transformers / Estimators

| Class | Type | Purpose |
|---|---|---|
| `Tokenizer` | Transformer | Split text → words |
| `StopWordsRemover` | Transformer | Drop common words |
| `StringIndexer` | Estimator | Categorical string → numeric index |
| `OneHotEncoder` | Estimator | Index → one-hot vector |
| `VectorAssembler` | Transformer | Merge feature columns → single vector |
| `StandardScaler` | Estimator | Mean/variance normalize |
| `LogisticRegression` | Estimator | Binary/multinomial classifier |
| `RandomForestClassifier` | Estimator | Tree ensemble |
| `LinearRegression` | Estimator | Continuous target |
| `KMeans` | Estimator | Clustering |

## Code Examples

```python
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.classification import LogisticRegression
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

# 1. Split
train, test = data.randomSplit([0.8, 0.2], seed=42)

# 2. Define stages
indexer = StringIndexer(inputCol="category", outputCol="categoryIdx")
assembler = VectorAssembler(
    inputCols=["categoryIdx", "feature1", "feature2"],
    outputCol="features")
lr = LogisticRegression(featuresCol="features", labelCol="label")

pipeline = Pipeline(stages=[indexer, assembler, lr])

# 3. Hyperparameter tuning with cross-validation
paramGrid = (ParamGridBuilder()
             .addGrid(lr.regParam, [0.01, 0.1, 1.0])
             .addGrid(lr.maxIter, [10, 50])
             .build())

cv = CrossValidator(estimator=pipeline,
                    estimatorParamMaps=paramGrid,
                    evaluator=BinaryClassificationEvaluator(),
                    numFolds=5)

cvModel = cv.fit(train)            # returns the best model

# 4. Evaluate
predictions = cvModel.transform(test)
auc = BinaryClassificationEvaluator().evaluate(predictions)

# 5. Persist
cvModel.bestModel.save("/path/to/model")
```

## Mental Models

- **"Transformer = function on DataFrame; Estimator = function that returns a Transformer"** — scikit-learn parallel: Estimator ~ `fit`, Transformer ~ `transform`.
- **"Trained models are Transformers"** — `lr.fit(train)` returns an `LogisticRegressionModel` (Transformer).
- **"Features must be in one vector column"** — `VectorAssembler` is almost always the second-to-last stage.
- **"For trees, skip one-hot"** — spark.ml trees can use categorical indices directly.

## Anti-patterns

- **Using `spark.mllib` for new work**: that's the legacy RDD API in maintenance mode. Use `spark.ml`.
- **Forgetting `VectorAssembler` before model fitting**: ML algorithms expect one features vector column.
- **One-hot encoding for tree models**: unnecessary; let trees handle the indices.
- **Tuning without cross-validation**: easy to overfit to a single train/test split — use `CrossValidator`.

## Key Takeaways

1. Use `spark.ml` (DataFrame-based), not `spark.mllib` (RDD-based, legacy).
2. **Transformer (`.transform`) vs Estimator (`.fit`)**: estimators produce transformers.
3. **Pipeline** chains stages; itself an Estimator.
4. **`VectorAssembler`** combines feature columns into the single `features` vector that models need.
5. **`CrossValidator` + `ParamGridBuilder`** for k-fold hyperparameter search.
6. **Tree models** handle categorical indices natively (no one-hot needed).

## Connects To
- **Ch 3**: DataFrame API (everything here is built on it)
- **Ch 11**: Productionizing, MLflow, deployment patterns
- **Exam Sec 1**: MLlib is listed as a Spark module
