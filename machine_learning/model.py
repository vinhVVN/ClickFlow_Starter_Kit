"""ML13/ML14 train, evaluate và score đúng pipeline EPP v4."""

from datetime import datetime, timezone
from time import perf_counter

from pyspark import SparkContext
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.column import _to_java_column
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS, RANDOM_SEED, SOURCE_ID


def vector_to_array(col, dtype: str = "float64") -> Column:
    """Chuyển MLlib Vector sang Array bằng JVM thuần, không cần import pandas."""
    sc = SparkContext._active_spark_context
    assert sc is not None and sc._jvm is not None
    return Column(
        sc._jvm.org.apache.spark.ml.functions.vector_to_array(_to_java_column(col), dtype)
    )


EVALUATION_COLUMNS = (
    "model_version", "split", "eligible_count", "positive_count",
    "threshold", "precision", "recall", "f1", "roc_auc", "pr_auc",
    "training_seconds", "evaluated_at",
)

EVALUATION_SCHEMA = StructType([
    StructField("model_version", StringType(), True),
    StructField("split", StringType(), True),
    StructField("eligible_count", LongType(), True),
    StructField("positive_count", LongType(), True),
    StructField("threshold", DoubleType(), True),
    StructField("precision", DoubleType(), True),
    StructField("recall", DoubleType(), True),
    StructField("f1", DoubleType(), True),
    StructField("roc_auc", DoubleType(), True),
    StructField("pr_auc", DoubleType(), True),
    StructField("training_seconds", DoubleType(), True),
    StructField("evaluated_at", TimestampType(), True),
])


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


def evaluate_constant_baseline(split_counts: dict, split: str,
                               train_prevalence: float,
                               threshold: float = 0.5) -> dict:
    """Baseline constant dự đoán xác suất bằng tỷ lệ lớp dương của tập train."""
    classes = split_counts.get(split, {})
    negatives = int(classes.get(0, 0))
    positives = int(classes.get(1, 0))
    count = negatives + positives
    prevalence = float(train_prevalence)
    thr = float(threshold)
    has_both = count > 0 and positives not in (0, count)
    pr_auc = positives / count if has_both else None
    roc_auc = 0.5 if has_both else None
    if prevalence >= thr:
        tp, fp, fn = positives, negatives, 0
    else:
        tp, fp, fn = 0, 0, positives
    precision = tp / (tp + fp) if tp + fp else None
    recall = tp / (tp + fn) if tp + fn else None
    f1 = 2 * precision * recall / (precision + recall) if precision is not None and recall is not None and precision + recall else None
    return {
        "split": split,
        "row_count": count,
        "positive_count": positives,
        "threshold": thr,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
    }


def build_evaluation_record(model_version: str, metrics: dict,
                            training_seconds: float,
                            evaluated_at: datetime | None = None) -> dict:
    """Chuyển dict metric sang đúng schema `gold.ml_evaluation`."""
    if not model_version:
        raise ValueError("model_version không được rỗng")
    return {
        "model_version": str(model_version),
        "split": str(metrics["split"]),
        "eligible_count": int(metrics["row_count"]),
        "positive_count": int(metrics["positive_count"]),
        "threshold": float(metrics["threshold"]),
        "precision": None if metrics.get("precision") is None else float(metrics["precision"]),
        "recall": None if metrics.get("recall") is None else float(metrics["recall"]),
        "f1": None if metrics.get("f1") is None else float(metrics["f1"]),
        "roc_auc": None if metrics.get("roc_auc") is None else float(metrics["roc_auc"]),
        "pr_auc": None if metrics.get("pr_auc") is None else float(metrics["pr_auc"]),
        "training_seconds": float(training_seconds),
        "evaluated_at": evaluated_at or datetime.now(timezone.utc),
    }


def write_ml_evaluation(spark: SparkSession, records: list[dict],
                        evaluation_table: str = "gold.ml_evaluation") -> None:
    """MERGE idempotent vào `gold.ml_evaluation` theo khóa `(model_version, split)`."""
    if not records:
        raise ValueError("records đánh giá không được rỗng")
    if not evaluation_table or any(ch in evaluation_table for ch in " ;'\""):
        raise ValueError("evaluation_table không hợp lệ")
    for record in records:
        missing = sorted(set(EVALUATION_COLUMNS).difference(record))
        if missing:
            raise ValueError("evaluation record thiếu: " + ", ".join(missing))
    rows = spark.createDataFrame(records, schema=EVALUATION_SCHEMA).select(*EVALUATION_COLUMNS)
    if not spark.catalog.tableExists(evaluation_table):
        rows.limit(0).write.format("delta").mode("error").saveAsTable(evaluation_table)
    rows.createOrReplaceTempView("_epp_eval_new")
    spark.sql(f"""
        MERGE INTO {evaluation_table} AS target
        USING _epp_eval_new AS source
        ON target.model_version = source.model_version
           AND target.split = source.split
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
