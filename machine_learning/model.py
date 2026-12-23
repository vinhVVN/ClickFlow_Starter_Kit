"""ML13/ML14 train, evaluate và score đúng pipeline EPP v4."""

from time import perf_counter

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, functions as F

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS, RANDOM_SEED, SOURCE_ID


def _prepare(frame: DataFrame, include_label: bool = True) -> DataFrame:
    out = frame
    for name in FEATURE_COLUMNS:
        out = out.withColumn(name, F.coalesce(F.col(name).cast("double"), F.lit(0.0)))
    if include_label:
        out = out.withColumn("label", F.col("label").cast("double"))
    return out


def build_epp_rf_pipeline(num_trees: int = 200, max_depth: int = 8,
                          min_instances_per_node: int = 2,
                          seed: int = RANDOM_SEED) -> Pipeline:
    assembler = VectorAssembler(inputCols=list(FEATURE_COLUMNS), outputCol="features",
                                handleInvalid="error")
    rf = RandomForestClassifier(
        featuresCol="features", labelCol="label", numTrees=num_trees,
        maxDepth=max_depth, minInstancesPerNode=min_instances_per_node, seed=seed,
    )
    return Pipeline(stages=[assembler, rf])


def _validate_dataset(dataset: DataFrame, observation_t: int) -> None:
    if observation_t not in OBSERVATION_WINDOWS:
        raise ValueError(f"T phải thuộc {OBSERVATION_WINDOWS}")
    required = {"source_id", "split", "observation_interaction_count", "label", *FEATURE_COLUMNS}
    missing = sorted(required.difference(dataset.columns))
    if missing:
        raise ValueError("Gold feature thiếu cột: " + ", ".join(missing))
    if dataset.filter(F.col("source_id") != SOURCE_ID).limit(1).count():
        raise ValueError("Gold feature chứa source ngoài Cosmetics")
    if dataset.filter(F.col("observation_interaction_count") != observation_t).limit(1).count():
        raise ValueError("Gold feature chứa T khác policy đang train")


def validate_training_splits(dataset: DataFrame, observation_t: int) -> dict:
    """Chặn train/eval nếu split có nhãn thiếu một trong hai lớp."""
    _validate_dataset(dataset, observation_t)
    counts = (dataset.filter(F.col("split").isin("train", "validation", "test")
                             & F.col("label").isNotNull())
              .groupBy("split", "label").count().collect())
    result = {split: {} for split in ("train", "validation", "test")}
    for row in counts:
        result[row["split"]][row["label"]] = row["count"]
    for split, classes in result.items():
        if set(classes) != {0, 1}:
            raise ValueError(f"{split} phải có cả label 0 và 1; thực tế: {classes}")
    return result


def train_epp_model(dataset: DataFrame, observation_t: int = 5,
                    num_trees: int = 200, max_depth: int = 8,
                    min_instances_per_node: int = 2):
    """Fit chỉ trên split train; validation/test không đi vào fit."""
    _validate_dataset(dataset, observation_t)
    train = _prepare(dataset.filter((F.col("split") == "train") & F.col("label").isNotNull()))
    counts = train.groupBy("label").count().collect()
    if {row["label"] for row in counts} != {0.0, 1.0}:
        raise ValueError("train phải có đủ cả label 0 và 1")
    start = perf_counter()
    model = build_epp_rf_pipeline(num_trees, max_depth, min_instances_per_node).fit(train)
    return model, round(perf_counter() - start, 3)


def score_epp_model(model, features: DataFrame) -> DataFrame:
    scored = model.transform(_prepare(features, include_label=False))
    return scored.withColumn("probability_positive", vector_to_array("probability").getItem(1).cast("double"))


def choose_threshold(scored: DataFrame) -> tuple[float, dict]:
    best = (0.5, {"threshold": 0.5, "precision": 0.0, "recall": 0.0, "f1": 0.0})
    for threshold in [round(i / 100, 2) for i in range(5, 76, 5)]:
        row = scored.select(
            F.sum(F.when((F.col("probability_positive") >= threshold) & (F.col("label") == 1), 1).otherwise(0)).alias("tp"),
            F.sum(F.when((F.col("probability_positive") >= threshold) & (F.col("label") == 0), 1).otherwise(0)).alias("fp"),
            F.sum(F.when((F.col("probability_positive") < threshold) & (F.col("label") == 1), 1).otherwise(0)).alias("fn"),
        ).first()
        tp, fp, fn = int(row.tp or 0), int(row.fp or 0), int(row.fn or 0)
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        if f1 > best[1]["f1"]:
            best = (threshold, {"threshold": threshold, "precision": precision, "recall": recall, "f1": f1})
    return best


def evaluate_epp_model(model, dataset: DataFrame, split: str, threshold: float) -> dict:
    frame = _prepare(dataset.filter((F.col("split") == split) & F.col("label").isNotNull()))
    scored = score_epp_model(model, frame).cache()
    count = scored.count()
    positives = scored.filter(F.col("label") == 1).count()
    metrics = {"split": split, "row_count": count, "positive_count": positives,
               "threshold": float(threshold)}
    if count and positives not in (0, count):
        metrics["pr_auc"] = float(BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR").evaluate(scored))
        metrics["roc_auc"] = float(BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC").evaluate(scored))
    else:
        metrics["pr_auc"] = None
        metrics["roc_auc"] = None
    pred = F.col("probability_positive") >= F.lit(float(threshold))
    row = scored.select(
        F.sum(F.when(pred & (F.col("label") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when(pred & (F.col("label") == 0), 1).otherwise(0)).alias("fp"),
        F.sum(F.when(~pred & (F.col("label") == 1), 1).otherwise(0)).alias("fn"),
    ).first()
    tp, fp, fn = int(row.tp or 0), int(row.fp or 0), int(row.fn or 0)
    metrics.update({"precision": tp / (tp + fp) if tp + fp else None,
                    "recall": tp / (tp + fn) if tp + fn else None})
    p, r = metrics["precision"], metrics["recall"]
    metrics["f1"] = 2 * p * r / (p + r) if p is not None and r is not None and p + r else None
    scored.unpersist()
    return metrics
