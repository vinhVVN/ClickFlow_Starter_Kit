"""ML10: Đánh giá mô hình độc lập trên Test/Validation bằng ngưỡng chốt từ Validation (pyspark.ml)."""
from datetime import datetime, timezone
from time import perf_counter
from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from machine_learning.train import compute_ranking_metrics, score_probability


def compute_classification_metrics(scored_df: DataFrame, threshold: float) -> dict:
    """Tính TP/FP/TN/FN, Precision, Recall, F1 và Brier Score thuần Spark tại ngưỡng cố định."""
    pred = F.col("prob_pos") >= F.lit(float(threshold))
    lbl_pos = F.col("label") == 1.0
    lbl_neg = F.col("label") == 0.0

    row = scored_df.agg(
        F.sum(F.when(pred & lbl_pos, 1).otherwise(0)).alias("tp"),
        F.sum(F.when(pred & lbl_neg, 1).otherwise(0)).alias("fp"),
        F.sum(F.when((~pred) & lbl_neg, 1).otherwise(0)).alias("tn"),
        F.sum(F.when((~pred) & lbl_pos, 1).otherwise(0)).alias("fn"),
        F.avg(F.pow(F.col("prob_pos") - F.col("label"), 2)).alias("brier_score"),
    ).first()

    tp, fp, tn, fn = int(row["tp"]), int(row["fp"]), int(row["tn"]), int(row["fn"])
    # Mẫu số = 0 -> trả None (không bịa số) theo đúng quy định ROLE_04_ML.md
    precision = tp / (tp + fp) if (tp + fp) > 0 else None
    recall = tp / (tp + fn) if (tp + fn) > 0 else None
    f1 = (
        (2.0 * precision * recall / (precision + recall))
        if (precision is not None and recall is not None and (precision + recall) > 0)
        else None
    )

    return {
        "threshold": float(threshold),
        "tp": tp,
        "fp": fp,
        "tn": tn,
        "fn": fn,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "brier_score": float(row["brier_score"]) if row["brier_score"] is not None else None,
    }


def evaluate_model(
    model: PipelineModel,
    dataset: DataFrame,
    split: str,
    threshold: float,
    model_version: str = "dev_local",
    training_seconds: float | None = None,
) -> dict:
    """Chấm điểm 1 model trên split chỉ định ('validation' hoặc 'test') với threshold cố định."""
    eval_df = dataset.filter((F.col("split") == F.lit(split)) & F.col("label").isNotNull())

    t0 = perf_counter()
    scored = score_probability(model, eval_df).cache()
    ranking = compute_ranking_metrics(scored)
    clf = compute_classification_metrics(scored, threshold=threshold)
    scored.unpersist()
    infer_sec = max(perf_counter() - t0, 1e-6)

    prevalence = ranking["prevalence"]
    pr_auc = ranking["pr_auc"]
    ap_lift = (pr_auc / prevalence) if (pr_auc is not None and prevalence and prevalence > 0) else None

    return {
        "model_version": model_version,
        "split": split,
        "eligible_count": ranking["row_count"],
        "positive_count": ranking["positive_count"],
        "prevalence": prevalence,
        "pr_auc": pr_auc,
        "ap_lift": ap_lift,
        "roc_auc": ranking["roc_auc"],
        "training_seconds": float(training_seconds) if training_seconds is not None else None,
        "inference_seconds": round(infer_sec, 3),
        "throughput_rows_per_sec": round(ranking["row_count"] / infer_sec, 1),
        "evaluated_at": datetime.now(timezone.utc),
        **clf,
    }


def to_ml_evaluation_row(metrics: dict) -> dict:
    """Chuyển dict kết quả sang đúng 12 cột của bảng gold.ml_evaluation trong contracts/tables.json."""
    return {
        "model_version": metrics["model_version"],
        "split": metrics["split"],
        "eligible_count": int(metrics["eligible_count"]),
        "positive_count": int(metrics["positive_count"]),
        "threshold": float(metrics["threshold"]),
        "precision": metrics["precision"],
        "recall": metrics["recall"],
        "f1": metrics["f1"],
        "roc_auc": metrics["roc_auc"],
        "pr_auc": metrics["pr_auc"],
        "training_seconds": metrics["training_seconds"],
        "evaluated_at": metrics["evaluated_at"],
    }


if __name__ == "__main__":
    raise NotImplementedError("CLI ghi bảng gold.ml_evaluation sẽ hoàn thiện ở ML13.")