"""ML12 registry dành riêng cho EPP v4 Cosmetics."""

import hashlib
import json
from datetime import datetime, timezone

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS, SOURCE_ID


REGISTRY_COLUMNS = (
    "model_version", "source_id", "model_type", "policy_version",
    "feature_schema_hash", "training_snapshot", "model_uri", "threshold",
    "trained_at", "status",
)


def epp_feature_schema_hash(observation_t: int) -> str:
    """Hash cả thứ tự 14 feature và T để chặn model/feature lệch policy."""
    if observation_t not in OBSERVATION_WINDOWS:
        raise ValueError(f"observation_t phải thuộc {OBSERVATION_WINDOWS}")
    payload = json.dumps({"observation_t": observation_t,
                          "feature_columns": list(FEATURE_COLUMNS)},
                         separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def make_epp_model_version(policy_version: str, batch_id: str) -> str:
    """Version deterministic theo policy/batch, phù hợp retry idempotent."""
    if not policy_version or not batch_id:
        raise ValueError("policy_version và batch_id không được rỗng")
    return f"random_forest_{policy_version}_{batch_id}"


def save_epp_model(model: PipelineModel, models_root_uri: str,
                   model_version: str) -> str:
    """Lưu artifact lên local/HDFS, không overwrite version đã tồn tại."""
    if not models_root_uri or not model_version:
        raise ValueError("models_root_uri và model_version không được rỗng")
    model_uri = f"{models_root_uri.rstrip('/')}/{model_version}"
    model.write().save(model_uri)
    return model_uri


def build_epp_registry_record(model_version: str, model_uri: str,
                              policy_version: str, observation_t: int,
                              threshold: float, training_snapshot: str,
                              status: str = "CANDIDATE") -> dict:
    if status not in {"CANDIDATE", "ACTIVE", "RETIRED"}:
        raise ValueError("status không hợp lệ")
    return {
        "model_version": model_version,
        "source_id": SOURCE_ID,
        "model_type": "random_forest",
        "policy_version": policy_version,
        "feature_schema_hash": epp_feature_schema_hash(observation_t),
        "training_snapshot": training_snapshot,
        "model_uri": model_uri,
        "threshold": float(threshold),
        "trained_at": datetime.now(timezone.utc),
        "status": status,
    }


def register_epp_model(spark: SparkSession, record: dict,
                       registry_table: str = "gold.model_registry",
                       activate: bool = False) -> None:
    """MERGE metadata; activate chỉ model cùng source/policy."""
    missing = sorted(set(REGISTRY_COLUMNS).difference(record))
    if missing:
        raise ValueError("registry record thiếu: " + ", ".join(missing))
    if not spark.catalog.tableExists(registry_table):
        spark.createDataFrame([record]).select(*REGISTRY_COLUMNS).limit(0).write \
            .format("delta").mode("error").saveAsTable(registry_table)
    row_df = spark.createDataFrame([record]).select(*REGISTRY_COLUMNS)
    row_df.createOrReplaceTempView("_epp_registry_new")
    spark.sql(f"""
        MERGE INTO {registry_table} AS target
        USING _epp_registry_new AS source
        ON target.model_version = source.model_version
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    if activate:
        source = record["source_id"].replace("'", "''")
        policy = record["policy_version"].replace("'", "''")
        version = record["model_version"].replace("'", "''")
        spark.sql(f"""
            UPDATE {registry_table}
            SET status = CASE WHEN model_version = '{version}' THEN 'ACTIVE' ELSE 'RETIRED' END
            WHERE source_id = '{source}' AND policy_version = '{policy}'
        """)


def load_active_epp_model(spark: SparkSession, policy_version: str,
                          observation_t: int,
                          registry_table: str = "gold.model_registry") -> tuple[PipelineModel, dict]:
    """Load duy nhất model ACTIVE đúng policy và hash feature/T."""
    rows = (spark.table(registry_table)
            .filter((F.col("source_id") == SOURCE_ID)
                    & (F.col("policy_version") == policy_version)
                    & (F.col("status") == "ACTIVE"))
            .collect())
    if len(rows) != 1:
        raise RuntimeError(f"Cần đúng 1 model ACTIVE cho {policy_version}, thấy {len(rows)}")
    meta = rows[0].asDict()
    expected = epp_feature_schema_hash(observation_t)
    if meta["feature_schema_hash"] != expected:
        raise ValueError("feature_schema_hash không khớp EPP v4/T")
    return PipelineModel.load(meta["model_uri"]), meta
