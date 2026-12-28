"""Tuning T cho EPP v4, chọn bằng validation và không đụng test."""

from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from machine_learning.model import vector_to_array
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import DataFrame, functions as F

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS, RANDOM_SEED


def _rf_frame(frame: DataFrame) -> DataFrame:
    out = frame.filter(F.col("label").isNotNull())
    for name in FEATURE_COLUMNS:
        out = out.withColumn(name, F.coalesce(F.col(name).cast("double"), F.lit(0.0)))
    return out.withColumn("label", F.col("label").cast("double"))


def tune_observation_t(dataset: DataFrame, t_values=OBSERVATION_WINDOWS,
                       num_trees: int = 200, max_depth: int = 8) -> dict:
    """Train RF cho từng T, chọn theo validation PR-AUC.

    Test split không được đọc trong hàm này. Model trả về chỉ là model ứng viên;
    bước ML13 sẽ train lại model T đã khóa trên train/validation theo quy trình.
    """
    rows = []
    models = {}
    evaluator = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="probability", metricName="areaUnderPR")
    for observation_t in t_values:
        if observation_t not in OBSERVATION_WINDOWS:
            raise ValueError(f"T không hợp lệ: {observation_t}")
        train = _rf_frame(dataset.filter(
            (F.col("observation_interaction_count") == observation_t)
            & (F.col("split") == "train")))
        validation = _rf_frame(dataset.filter(
            (F.col("observation_interaction_count") == observation_t)
            & (F.col("split") == "validation")))
        if train.limit(1).count() == 0 or validation.limit(1).count() == 0:
            continue
        assembler = VectorAssembler(inputCols=list(FEATURE_COLUMNS), outputCol="features",
                                    handleInvalid="keep")
        rf = RandomForestClassifier(labelCol="label", featuresCol="features",
                                    numTrees=num_trees, maxDepth=max_depth,
                                    seed=RANDOM_SEED)
        model = rf.fit(assembler.transform(train))
        scored = (model.transform(assembler.transform(validation))
                  .withColumn("prob_pos", vector_to_array("probability").getItem(1)))
        pr_auc = float(evaluator.evaluate(scored))
        roc_auc = float(BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="probability",
            metricName="areaUnderROC").evaluate(scored))
        rows.append({"observation_t": observation_t,
                     "validation_pr_auc": pr_auc,
                     "validation_roc_auc": roc_auc,
                     "train_count": train.count(),
                     "validation_count": validation.count()})
        models[observation_t] = model
    if not rows:
        raise RuntimeError("Không có T nào đủ train và validation để tuning")
    selected = max(rows, key=lambda row: (row["validation_pr_auc"], row["validation_roc_auc"]))
    selected = dict(selected)
    selected["policy_version"] = f"epp_v4_cosmetics_t{selected['observation_t']:02d}"
    return {"selected": selected, "trials": rows, "models": models}
