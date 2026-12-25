"""ML07-ML09: Huấn luyện Constant baseline, Logistic Regression (P3) & Random Forest (pyspark.ml)."""
from time import perf_counter
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, SQLTransformer, StandardScaler, VectorAssembler
from machine_learning.model import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
import itertools
import random
from machine_learning.features import FEATURE_COLUMNS

SEED = 42

# Phân nhóm cột theo đúng tiền xử lý P3 trong Full_baseline.ipynb
BINARY_COLS = ["is_returning_user", "last_is_cart"]
RATIO_COLS = ["view_ratio", "user_past_conv_rate", "user_smoothed_conversion_rate"]
NUMERIC_COLS = ["cart_count", "remove_count", "unique_products", "cart_to_view_ratio"]
SKEWED_COLS = [
    "user_past_purchases", "user_past_events", "user_past_sessions",
    "user_sessions_30d", "cart_event_value_proxy", "cutoff_mean_price",
    "max_popularity", "elapsed_seconds",
]
STRUCTURAL_COLS = ["product_dwell_time", "hours_since_last_session"]
MEDIAN_IMPUTE_COLS = RATIO_COLS + NUMERIC_COLS + SKEWED_COLS


def _prepare_ml_frame(df: DataFrame) -> DataFrame:
    """Ép toàn bộ FEATURE_COLUMNS (và label nếu có) sang kiểu double cho pyspark.ml."""
    out = df
    for col_name in FEATURE_COLUMNS:
        out = out.withColumn(col_name, F.col(col_name).cast("double"))
    if "label" in out.columns:
        out = out.withColumn("label", F.col("label").cast("double"))
    return out


def add_class_weights(train_df: DataFrame) -> DataFrame:
    """ML09: Tính trọng số cân bằng lớp CHỈ trên tập train (không chạm val/test)."""
    stats = train_df.agg(
        F.count("*").alias("total"),
        F.sum(F.when(F.col("label") == 1.0, 1).otherwise(0)).alias("pos"),
    ).first()
    total, pos = int(stats["total"]), int(stats["pos"])
    neg = total - pos
    if pos == 0 or neg == 0:
        return train_df.withColumn("class_weight", F.lit(1.0))

    # Balanced weight: N / (2 * count_class)
    w_pos, w_neg = total / (2.0 * pos), total / (2.0 * neg)
    return train_df.withColumn(
        "class_weight",
        F.when(F.col("label") == 1.0, F.lit(w_pos)).otherwise(F.lit(w_neg)),
    )


def _fill_all_null_cols_on_train(train_df: DataFrame, cols: list[str]) -> DataFrame:
    """Phòng trường hợp cột nào đó toàn NULL trên mẫu nhỏ khiến Imputer báo lỗi."""
    counts = train_df.agg(*[F.count(c).alias(c) for c in cols]).first()
    all_null = [c for c in cols if counts[c] == 0]
    return train_df.fillna(0.0, subset=all_null) if all_null else train_df


def build_lr_pipeline(
    train_df: DataFrame,
    use_weights: bool = False,
    reg_param: float = 0.01,
    max_iter: int = 100,
) -> tuple[DataFrame, Pipeline]:
    """ML07: Logistic Regression + tiền xử lý P3 (22 cột: Imputer -> log1p -> sin/cos -> StandardScaler)."""
    train_ready = _fill_all_null_cols_on_train(train_df, MEDIAN_IMPUTE_COLS)

    # 1. Imputer median fit CHỈ trên train cho ratios, numeric và skewed
    imp_out = [f"{c}_imp" for c in MEDIAN_IMPUTE_COLS]
    imputer = Imputer(inputCols=MEDIAN_IMPUTE_COLS, outputCols=imp_out, strategy="median")

    # 2. SQLTransformer thực hiện đúng các phép biến đổi P3 (lưu thẳng được vào PipelineModel)
    sql_exprs = [
        "*",
        # Binary: điền 0 nếu thiếu
        *[f"COALESCE({c}, 0.0) AS {c}_p3" for c in BINARY_COLS],
        # Skewed (8 cột): log1p sau khi đã impute median
        *[f"LN(1.0 + GREATEST({c}_imp, 0.0)) AS {c}_log" for c in SKEWED_COLS],
        # Structural (2 cột): điền 0 rồi log1p
        *[f"LN(1.0 + GREATEST(COALESCE({c}, 0.0), 0.0)) AS {c}_log" for c in STRUCTURAL_COLS],
        # Missing indicator cho product_dwell_time (đúng như P3)
        "CASE WHEN product_dwell_time IS NULL THEN 1.0 ELSE 0.0 END AS product_dwell_time_missing",
        # Mã hóa tuần hoàn sin/cos cho start_hour (0..23)
        "SIN(2.0 * PI() * COALESCE(start_hour, 12.0) / 24.0) AS start_hour_sin",
        "COS(2.0 * PI() * COALESCE(start_hour, 12.0) / 24.0) AS start_hour_cos",
    ]
    p3_transform = SQLTransformer(statement=f"SELECT {', '.join(sql_exprs)} FROM __THIS__")

    # 3. Chuẩn hóa StandardScaler cho 14 cột (numeric + skewed_log + structural_log)
    to_scale = (
        [f"{c}_imp" for c in NUMERIC_COLS]
        + [f"{c}_log" for c in SKEWED_COLS]
        + [f"{c}_log" for c in STRUCTURAL_COLS]
    )
    scale_asm = VectorAssembler(inputCols=to_scale, outputCol="scale_raw", handleInvalid="keep")
    scaler = StandardScaler(inputCol="scale_raw", outputCol="scale_vec", withMean=True, withStd=True)

    # 4. Ghép 8 cột không scale + 14 cột đã scale = đủ 22 cột P3
    unscaled = (
        [f"{c}_p3" for c in BINARY_COLS]
        + [f"{c}_imp" for c in RATIO_COLS]
        + ["product_dwell_time_missing", "start_hour_sin", "start_hour_cos"]
    )
    final_asm = VectorAssembler(inputCols=[*unscaled, "scale_vec"], outputCol="features", handleInvalid="keep")

    lr_kwargs = dict(featuresCol="features", labelCol="label", maxIter=max_iter, regParam=reg_param)
    if use_weights:
        train_ready = add_class_weights(train_ready)
        lr_kwargs["weightCol"] = "class_weight"

    lr = LogisticRegression(**lr_kwargs)
    return train_ready, Pipeline(stages=[imputer, p3_transform, scale_asm, scaler, final_asm, lr])


def build_rf_pipeline(
    train_df: DataFrame,
    num_trees: int = 30,
    max_depth: int = 6,
    min_instances_per_node: int = 20,
    use_weights: bool = False,
    seed: int = SEED,
) -> tuple[DataFrame, Pipeline]:
    """ML08: Random Forest + fill 0 & missing indicators (khớp ramdom_forest.ipynb, không cần log1p/scale)."""
    train_ready = train_df

    # Điền 0 cho các cột thiếu + thêm 2 cờ missing cho product_dwell_time và hours_since_last_session
    rf_exprs = [
        "*",
        *[f"COALESCE({c}, 0.0) AS {c}_rf" for c in FEATURE_COLUMNS],
        "CASE WHEN product_dwell_time IS NULL THEN 1.0 ELSE 0.0 END AS product_dwell_time_missing",
        "CASE WHEN hours_since_last_session IS NULL THEN 1.0 ELSE 0.0 END AS hours_since_last_session_missing",
    ]
    rf_prep = SQLTransformer(statement=f"SELECT {', '.join(rf_exprs)} FROM __THIS__")
    rf_cols = [f"{c}_rf" for c in FEATURE_COLUMNS] + [
        "product_dwell_time_missing",
        "hours_since_last_session_missing",
    ]
    assembler = VectorAssembler(inputCols=rf_cols, outputCol="features", handleInvalid="keep")

    rf_kwargs = dict(
        featuresCol="features",
        labelCol="label",
        numTrees=num_trees,
        maxDepth=max_depth,
        minInstancesPerNode=min_instances_per_node,
        seed=seed,
    )
    if use_weights:
        train_ready = add_class_weights(train_ready)
        rf_kwargs["weightCol"] = "class_weight"

    rf = RandomForestClassifier(**rf_kwargs)
    return train_ready, Pipeline(stages=[rf_prep, assembler, rf])


def score_probability(model: PipelineModel, df: DataFrame) -> DataFrame:
    """Chạy model.transform và tách xác suất lớp dương thành cột 'prob_pos'."""
    scored = model.transform(_prepare_ml_frame(df))
    return scored.withColumn("prob_pos", vector_to_array("probability").getItem(1).cast("double"))


def compute_ranking_metrics(scored_df: DataFrame) -> dict:
    """Tính PR-AUC, ROC-AUC và class prevalence thuần Spark."""
    eval_pr = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="prob_pos", metricName="areaUnderPR")
    eval_roc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="prob_pos", metricName="areaUnderROC")
    stats = scored_df.agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("label") == 1.0, 1).otherwise(0)).alias("pos"),
    ).first()
    n, pos = int(stats["n"]), int(stats["pos"])
    return {
        "row_count": n,
        "positive_count": pos,
        "prevalence": (pos / n) if n else None,
        "pr_auc": float(eval_pr.evaluate(scored_df)) if 0 < pos < n else None,
        "roc_auc": float(eval_roc.evaluate(scored_df)) if 0 < pos < n else None,
    }


def evaluate_constant_baseline(train_df: DataFrame, val_df: DataFrame) -> dict:
    """ML07: Constant baseline — dự đoán mọi phiên bằng tỷ lệ mua (base_rate) của tập train."""
    row = train_df.agg(F.avg("label").alias("base_rate")).first()
    base_rate = float(row["base_rate"]) if row["base_rate"] is not None else 0.0
    scored = _prepare_ml_frame(val_df).withColumn("prob_pos", F.lit(base_rate))
    metrics = compute_ranking_metrics(scored)
    metrics["model_name"] = "constant_baseline"
    metrics["constant_prob"] = base_rate
    return metrics


def find_best_threshold(
    scored_val: DataFrame,
    grid: list[float] | None = None,
) -> tuple[float, dict]:
    """ML09: Quét lưới ngưỡng trên tập Validation (thuần Spark) để chốt threshold tối ưu F1."""
    thresholds = grid or [round(0.05 * i, 2) for i in range(1, 16)]  # 0.05 -> 0.75
    best_thr, best_f1, best_stats = 0.5, -1.0, {}

    # Tính TP/FP/FN cho tất cả ngưỡng trong 1 lần duyệt Spark duy nhất
    agg_exprs = []
    for i, t in enumerate(thresholds):
        pred = F.col("prob_pos") >= F.lit(t)
        agg_exprs.extend([
            F.sum(F.when(pred & (F.col("label") == 1.0), 1).otherwise(0)).alias(f"tp_{i}"),
            F.sum(F.when(pred & (F.col("label") == 0.0), 1).otherwise(0)).alias(f"fp_{i}"),
            F.sum(F.when((~pred) & (F.col("label") == 1.0), 1).otherwise(0)).alias(f"fn_{i}"),
        ])
    counts = scored_val.agg(*agg_exprs).first()

    for i, t in enumerate(thresholds):
        tp, fp, fn = int(counts[f"tp_{i}"]), int(counts[f"fp_{i}"]), int(counts[f"fn_{i}"])
        prec = tp / (tp + fp) if (tp + fp) > 0 else 0.0
        rec = tp / (tp + fn) if (tp + fn) > 0 else 0.0
        f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
        if f1 > best_f1:
            best_thr, best_f1 = t, f1
            best_stats = {"threshold": t, "precision": prec, "recall": rec, "f1": f1, "tp": tp, "fp": fp, "fn": fn}

    return best_thr, best_stats


def tune_hyperparameters(
    model_family: str,
    param_grid: dict[str, list],
    train_df: DataFrame,
    val_df: DataFrame,
    metric: str = "pr_auc",
    max_trials: int | None = None,
    seed: int = SEED,
) -> dict:
    """ML09: Hàm tuning hyperparameter dùng lại cho 'lr' và 'rf' trên tập Validation.
    Args:
        model_family: 'lr' | 'rf'
        param_grid: dict tên tham số -> danh sách giá trị cần thử.
            - 'lr': use_weights, reg_param, max_iter
            - 'rf': num_trees, max_depth, min_instances_per_node, use_weights
        train_df: DataFrame tập train (đã chuẩn hóa bằng _prepare_ml_frame).
        val_df: DataFrame tập validation (tuyệt đối không truyền test vào đây).
        metric: Chỉ số chọn best model ('pr_auc' hoặc 'roc_auc' hoặc 'f1').
        max_trials: Nếu None -> chạy hết Grid Search; nếu là số nguyên -> lấy mẫu ngẫu nhiên (Random Search).
        seed: Seed cố định để tái lập kết quả.
    Returns:
        dict gồm: best_model, best_params, best_threshold, best_metrics, trials (list kết quả từng cấu hình).
    """
    builders = {
        "lr": build_lr_pipeline,
        "rf": build_rf_pipeline,
    }
    if model_family not in builders:
        raise ValueError(f"model_family phải thuộc {list(builders)}, nhận: {model_family}")
    # 1. Sinh toàn bộ tổ hợp tham số từ param_grid
    keys = list(param_grid.keys())
    combos = [dict(zip(keys, vals)) for vals in itertools.product(*(param_grid[k] for k in keys))]
    if max_trials is not None and max_trials < len(combos):
        rng = random.Random(seed)
        combos = rng.sample(combos, max_trials)
    builder = builders[model_family]
    trials = []
    best_score, best_model, best_params, best_thr, best_metrics = -1.0, None, None, 0.5, None
    # 2. Huấn luyện từng cấu hình trên train_df và chấm trên val_df
    for idx, params in enumerate(combos, 1):
        t0 = perf_counter()
        tr_ready, pipe = builder(train_df, **params)
        model = pipe.fit(tr_ready)
        train_sec = round(perf_counter() - t0, 3)
        scored_val = score_probability(model, val_df).cache()
        metrics = compute_ranking_metrics(scored_val)
        thr, thr_stats = find_best_threshold(scored_val)
        scored_val.unpersist()
        metrics.update(thr_stats)
        metrics["trial"] = idx
        metrics["model_family"] = model_family
        metrics["params"] = params
        metrics["train_seconds"] = train_sec
        trials.append(metrics)
        score = metrics.get(metric)
        if score is not None and score > best_score:
            best_score = score
            best_model = model
            best_params = params
            best_thr = thr
            best_metrics = metrics
    return {
        "best_model": best_model,
        "best_params": best_params,
        "best_threshold": best_thr,
        "best_metrics": best_metrics,
        "trials": sorted(trials, key=lambda r: r.get(metric) or -1.0, reverse=True),
    }



def train_candidates(dataset: DataFrame) -> dict:
    """Điều phối ML07-ML09: train Constant, LR (P3), LR_weighted (P3), RF và chọn theo Val PR-AUC."""
    train_df = _prepare_ml_frame(dataset.filter((F.col("split") == "train") & F.col("label").isNotNull())).cache()
    val_df = _prepare_ml_frame(dataset.filter((F.col("split") == "validation") & F.col("label").isNotNull())).cache()

    results = {"constant_baseline": evaluate_constant_baseline(train_df, val_df)}
    models = {}

    specs = [
        ("logistic_regression_p3", lambda: build_lr_pipeline(train_df, use_weights=False, reg_param=0.01)),
        ("logistic_regression_p3_weighted", lambda: build_lr_pipeline(train_df, use_weights=True, reg_param=0.01)),
        ("random_forest", lambda: build_rf_pipeline(train_df, num_trees=30, max_depth=6, use_weights=False)),
    ]

    for name, builder in specs:
        t0 = perf_counter()
        tr_ready, pipe = builder()
        model = pipe.fit(tr_ready)
        train_sec = round(perf_counter() - t0, 3)

        scored_val = score_probability(model, val_df).cache()
        metrics = compute_ranking_metrics(scored_val)
        thr, thr_stats = find_best_threshold(scored_val)
        scored_val.unpersist()

        metrics.update(thr_stats)
        metrics["model_name"] = name
        metrics["train_seconds"] = train_sec
        results[name] = metrics
        models[name] = model

    train_df.unpersist()
    val_df.unpersist()

    best_name = max(models.keys(), key=lambda k: results[k]["pr_auc"] or -1.0)
    return {
        "best_model_name": best_name,
        "best_model": models[best_name],
        "best_threshold": results[best_name]["threshold"],
        "models": models,
        "validation_results": results,
    }


if __name__ == "__main__":
    raise NotImplementedError("CLI train ghi HDFS/model_registry sẽ hoàn thiện ở ML12-ML13.")