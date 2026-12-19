"""ML12: Lưu/load PipelineModel và quản lý phiên bản trên gold.model_registry."""
import hashlib
import json
from datetime import datetime, timezone
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from machine_learning.features import FEATURE_COLUMNS

REGISTRY_COLUMNS = [
    "model_version",
    "source_id",
    "model_type",
    "policy_version",
    "feature_schema_hash",
    "training_snapshot",
    "model_uri",
    "threshold",
    "trained_at",
    "status",
]


def feature_schema_hash(columns: list[str] = FEATURE_COLUMNS) -> str:
    """Băm SHA-256 danh sách FEATURE_COLUMNS để phát hiện lệch schema khi load model."""
    raw = json.dumps(list(columns), separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def make_model_version(model_type: str, policy_version: str = "v1") -> str:
    """Sinh mã model_version duy nhất theo timestamp UTC (không overwrite model active)."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{model_type}_{policy_version}_{stamp}"


def save_model_artifact(model: PipelineModel, models_root_uri: str, model_version: str) -> str:
    """Lưu PipelineModel đầy đủ (gồm cả bước tiền xử lý P3/RF) ra HDFS hoặc thư mục local."""
    model_uri = f"{models_root_uri.rstrip('/')}/{model_version}"
    model.save(model_uri)  # Không dùng overwrite để bảo vệ các version cũ
    return model_uri


def build_registry_record(
    model_version: str,
    model_type: str,
    model_uri: str,
    threshold: float,
    training_snapshot: str,
    source_id: str = "multi_category",
    policy_version: str = "v1",
    status: str = "CANDIDATE",
) -> dict:
    """Tạo 1 bản ghi đúng 10 cột của bảng gold.model_registry."""
    return {
        "model_version": model_version,
        "source_id": source_id,
        "model_type": model_type,
        "policy_version": policy_version,
        "feature_schema_hash": feature_schema_hash(),
        "training_snapshot": training_snapshot,
        "model_uri": model_uri,
        "threshold": float(threshold),
        "trained_at": datetime.now(timezone.utc),
        "status": status,  # CANDIDATE | ACTIVE | RETIRED
    }


def register_and_activate(
    spark: SparkSession,
    record: dict,
    registry_table: str = "gold.model_registry",
    activate: bool = True,
) -> None:
    """Ghi model mới vào gold.model_registry; nếu activate=True thì chỉ giữ đúng 1 model ACTIVE."""
    row_df = spark.createDataFrame([record]).select(*REGISTRY_COLUMNS)
    row_df.createOrReplaceTempView("_ml_registry_new")

    # 1. MERGE bản ghi model mới theo khóa model_version (idempotent)
    spark.sql(f"""
        MERGE INTO {registry_table} AS t
        USING _ml_registry_new AS s
        ON t.model_version = s.model_version
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    # 2. Nếu kích hoạt làm ACTIVE -> chuyển mọi model ACTIVE cũ cùng (source_id, policy_version) sang RETIRED
    if activate:
        spark.sql(f"""
            UPDATE {registry_table}
            SET status = CASE
                WHEN model_version = '{record["model_version"]}' THEN 'ACTIVE'
                ELSE 'RETIRED'
            END
            WHERE source_id = '{record["source_id"]}'
              AND policy_version = '{record["policy_version"]}'
              AND (status = 'ACTIVE' OR model_version = '{record["model_version"]}')
        """)


def load_active_model(
    spark: SparkSession,
    source_id: str = "multi_category",
    policy_version: str = "v1",
    registry_table: str = "gold.model_registry",
) -> tuple[PipelineModel, dict]:
    """Truy vấn model ACTIVE từ gold.model_registry, kiểm tra schema hash rồi load PipelineModel."""
    rows = (
        spark.table(registry_table)
        .filter(
            (F.col("source_id") == F.lit(source_id))
            & (F.col("policy_version") == F.lit(policy_version))
            & (F.col("status") == F.lit("ACTIVE"))
        )
        .collect()
    )
    if len(rows) != 1:
        raise RuntimeError(f"ML_NOT_READY: cần đúng 1 model ACTIVE cho ({source_id}, {policy_version}), thấy {len(rows)}.")

    meta = rows[0].asDict()
    expected_hash = feature_schema_hash()
    if meta["feature_schema_hash"] != expected_hash:
        raise ValueError(
            f"Lệch feature_schema_hash: registry={meta['feature_schema_hash']} != code={expected_hash}"
        )

    return PipelineModel.load(meta["model_uri"]), meta