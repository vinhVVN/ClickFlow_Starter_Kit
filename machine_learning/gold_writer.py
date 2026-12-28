"""Chuẩn hóa và ghi purchase features theo đúng flow EPP v4 vào Delta Gold."""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS, SOURCE_ID, TIMEZONE


GOLD_COLUMNS = (
    "feature_id", "session_key", "source_id", "session_start", "session_end",
    "observation_time", "observation_interaction_count", "split",
    *FEATURE_COLUMNS, "label", "label_exclusion_reason", "policy_version",
    "is_current", "updated_batch_id", "feature_updated_at",
)


def prepare_purchase_features(features: DataFrame, policy_version: str,
                              batch_id: str, observation_t: int = 5) -> DataFrame:
    """Lọc một T production, thêm khóa/system columns và trả đúng grain Gold."""
    if features.sparkSession.conf.get("spark.sql.session.timeZone") != TIMEZONE:
        raise ValueError("Spark session phải dùng timezone UTC")
    if not policy_version or not batch_id:
        raise ValueError("policy_version và batch_id không được rỗng")
    if observation_t not in OBSERVATION_WINDOWS:
        raise ValueError(f"observation_t phải thuộc {OBSERVATION_WINDOWS}")
    required = {
        "session_key", "source_id", "session_start", "session_end",
        "observation_time", "observation_interaction_count", "split",
        *FEATURE_COLUMNS, "label", "label_exclusion_reason",
    }
    missing = sorted(required.difference(features.columns))
    if missing:
        raise ValueError("features thiếu cột: " + ", ".join(missing))
    if features.filter(F.col("source_id") != SOURCE_ID).limit(1).count():
        raise ValueError("features chứa source ngoài Cosmetics")
    if features.filter(F.col("session_key").isNull()).limit(1).count():
        raise ValueError("features có session_key NULL")

    selected = features.filter(F.col("observation_interaction_count") == observation_t)
    result = (selected
              .withColumn(
                  "feature_id",
                  F.sha2(F.to_json(F.array(
                      F.col("session_key"),
                      F.date_format(F.col("observation_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"),
                      F.lit(policy_version),
                  )), 256),
              )
              .withColumn("policy_version", F.lit(policy_version).cast(StringType()))
              .withColumn("is_current", F.lit(True))
              .withColumn("updated_batch_id", F.lit(batch_id).cast(StringType()))
              .withColumn("feature_updated_at", F.current_timestamp())
              .select(*GOLD_COLUMNS))
    duplicates = result.groupBy("feature_id").count().filter(F.col("count") > 1).limit(1)
    if duplicates.count():
        raise ValueError("features tạo trùng feature_id")
    return result


def merge_purchase_features(features: DataFrame, policy_version: str,
                            target_table: str = "gold.purchase_features") -> None:
    """Ghi snapshot đầy đủ Cosmetics/policy trong một Delta MERGE.

    Caller phải chứng minh input là snapshot đầy đủ và các bảng Silver ổn định.
    Các feature cũ không còn eligible được chuyển is_current=false cùng commit.
    """
    if not policy_version:
        raise ValueError("policy_version không được rỗng")
    if not target_table or any(ch in target_table for ch in " ;'\""):
        raise ValueError("target_table không hợp lệ")
    spark = features.sparkSession
    if not spark.catalog.tableExists(target_table):
        raise RuntimeError("Bảng đích chưa tồn tại; khởi tạo theo DDL/location đã duyệt: " + target_table)
    target = spark.table(target_table)
    if target.dtypes != features.dtypes:
        raise RuntimeError(f"Bảng đích không đúng schema EPP v4: target={target.dtypes}; input={features.dtypes}")
    if not features.limit(1).count():
        raise ValueError("Snapshot EPP rỗng; không thể vô hiệu hóa feature hiện hành")
    if features.filter(F.col("feature_id").isNull()).limit(1).count():
        raise ValueError("feature_id không được NULL")
    if features.groupBy("feature_id").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Snapshot chứa feature_id trùng")
    if features.filter(~F.col("source_id").eqNullSafe(F.lit(SOURCE_ID)) | ~F.col("policy_version").eqNullSafe(F.lit(policy_version))).limit(1).count():
        raise ValueError("Snapshot chứa nguồn hoặc policy không hợp lệ")

    source_id_sql = SOURCE_ID.replace("'", "''")
    policy_sql = policy_version.replace("'", "''")
    features.createOrReplaceTempView("_epp_purchase_features_new")
    spark.sql(f"""
        MERGE INTO {target_table} AS target
        USING _epp_purchase_features_new AS source
        ON target.feature_id = source.feature_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE
             AND target.source_id = '{source_id_sql}'
             AND target.policy_version = '{policy_sql}'
             AND target.is_current = true
             THEN UPDATE SET target.is_current = false
    """)
