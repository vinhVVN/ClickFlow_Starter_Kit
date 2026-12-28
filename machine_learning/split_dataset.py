"""ML06: Chia tập Train / Validation / Test theo thời gian (UTC), chống rò rỉ xuyên biên."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CLOSURE_SECONDS = 30 * 60  # 30 phút đóng phiên — dùng kiểm tra không chạm biên tập sau

# Mốc chia thời gian chuẩn ClickFlow cho Multi-category (UTC, [start, end))
SPLIT_WINDOWS = [
    ("train", "2019-10-01T00:00:00Z", "2019-10-21T00:00:00Z"),
    ("validation", "2019-10-21T00:00:00Z", "2019-10-27T00:00:00Z"),
    ("test", "2019-10-27T00:00:00Z", "2019-11-01T00:00:00Z"),
]


def _in_partition(start_iso: str, end_iso: str) -> F.Column:
    """Kiểm tra toàn bộ phiên (kể cả cửa sổ đóng +30 phút) nằm gọn trong [start, end)."""
    start_ts = F.to_timestamp(F.lit(start_iso))
    end_ts = F.to_timestamp(F.lit(end_iso))
    return (
        (F.col("session_start") >= start_ts)
        & (F.col("observation_time") >= start_ts)
        & (F.col("observation_time") < end_ts)
        # Dấu < nghiêm ngặt: nếu session_end + 30m chạm đúng mốc end thì vẫn loại để tránh chạm cửa sổ nhãn
        & (F.unix_timestamp("session_end") + CLOSURE_SECONDS < F.unix_timestamp(end_ts))
    )


def assign_temporal_split(
    features: DataFrame,
    source_id: str = "multi_category",
    windows: list[tuple[str, str, str]] = SPLIT_WINDOWS,
) -> DataFrame:
    """Gán cột split ('train' / 'validation' / 'test' / NULL) theo quy tắc ML06."""
    # Chỉ gán split cho nguồn mục tiêu (mặc định multi_category), đã có nhãn hợp lệ và đã chốt phiên
    eligible = (
        (F.col("source_id") == F.lit(source_id))
        & F.col("label").isNotNull()
        & F.coalesce(F.col("is_finalized"), F.lit(False))
        & (~F.coalesce(F.col("is_censored"), F.lit(True)))
        & F.col("session_start").isNotNull()
        & F.col("observation_time").isNotNull()
        & F.col("session_end").isNotNull()
    )

    # Nếu bảng đã có cột is_current (khi tích hợp Delta ở ML11), chỉ đưa bản ghi hiện hành vào split
    if "is_current" in features.columns:
        eligible = eligible & F.coalesce(F.col("is_current"), F.lit(False))

    # Gán tên split tương ứng; mọi phiên cắt biên / nguồn khác / chưa có nhãn đều giữ split = NULL
    split_col = F.lit(None).cast("string")
    for name, start_iso, end_iso in reversed(windows):
        split_col = F.when(eligible & _in_partition(start_iso, end_iso), F.lit(name)).otherwise(split_col)

    return features.withColumn("split", split_col.cast("string"))


def dataset_counts(features: DataFrame) -> DataFrame:
    """Thống kê số lượng mẫu theo nguồn, tập split và nhãn (kiểm tra class prevalence)."""
    return (
        features
        .groupBy("source_id", "split", "label")
        .agg(F.count("*").cast("bigint").alias("row_count"))
        .orderBy("source_id", "split", "label")
    )


if __name__ == "__main__":
    raise NotImplementedError("CLI ghi Delta sẽ triển khai ở ML11.")