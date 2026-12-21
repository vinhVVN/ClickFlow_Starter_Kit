"""Chuẩn hóa và ghi purchase features theo đúng flow EPP v4 vào Delta Gold."""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType

from machine_learning.config import FEATURE_COLUMNS, OBSERVATION_WINDOWS, SOURCE_ID, TIMEZONE


GOLD_COLUMNS = (
    "feature_id", "session_key", "source_id", "session_start", "session_end",
    "observation_time", "observation_interaction_count", "split",
    *FEATURE_COLUMNS, "label", "label_exclusion_reason", "policy_version",
    "is_current", "updated_batch_id",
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
                      F.col("observation_interaction_count").cast("string"),
                      F.lit(policy_version),
                  )), 256),
              )
              .withColumn("policy_version", F.lit(policy_version).cast(StringType()))
              .withColumn("is_current", F.lit(True))
              .withColumn("updated_batch_id", F.lit(batch_id).cast(StringType()))
              .select(*GOLD_COLUMNS))
    duplicates = result.groupBy("feature_id").count().filter(F.col("count") > 1).limit(1)
    if duplicates.count():
        raise ValueError("features tạo trùng feature_id")
    return result


def merge_purchase_features(features: DataFrame, target_table: str = "gold.purchase_features") -> None:
    """MERGE theo feature_id; tự tạo bảng mới nếu target chưa tồn tại.

    Không drop hoặc overwrite bảng đang có. Nếu bảng cũ khác grain EPP v4,
    job dừng để người vận hành quyết định migration an toàn.
    """
    if not target_table or any(ch in target_table for ch in " ;'\""):
        raise ValueError("target_table không hợp lệ")
    spark = features.sparkSession
    if not spark.catalog.tableExists(target_table):
        database = target_table.split(".", 1)[0] if "." in target_table else None
        if database:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS `{database}`")
        (features.limit(0).write.format("delta").mode("error").saveAsTable(target_table))
    target = spark.table(target_table)
    missing = sorted(set(GOLD_COLUMNS).difference(target.columns))
    if missing:
        raise RuntimeError("Bảng đích không đúng grain EPP v4; thiếu cột: " + ", ".join(missing))
    if features.filter(F.col("feature_id").isNull()).limit(1).count():
        raise ValueError("feature_id không được NULL")

    from delta.tables import DeltaTable
    delta = DeltaTable.forName(spark, target_table)
    (delta.alias("target")
          .merge(features.alias("source"), "target.feature_id = source.feature_id")
          .whenMatchedUpdateAll()
          .whenNotMatchedInsertAll()
          .execute())
