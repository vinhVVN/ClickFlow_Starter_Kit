"""ML05: Gắn nhãn purchase tương lai kèm kiểm tra session finalization & coverage ±30 phút."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from machine_learning.features import _make_session_key

CLOSURE_SECONDS = 30 * 60  # 30 phút không hoạt động để xác nhận phiên đã kết thúc (closure window)


def _join_session_and_coverage(
    features: DataFrame,
    sessions: DataFrame,
    progress: DataFrame,
) -> DataFrame:
    """Bước 1: Nối metadata phiên từ TV3 (silver.fact_sessions) và mốc coverage từ TV2 (silver.source_progress)."""
    # Chỉ lấy 4 cột metadata của phiên — tuyệt đối không lấy các cột tổng cả phiên làm feature
    sess = sessions.select(
        "session_key",
        "source_id",
        F.col("session_start").alias("_s_start"),
        F.col("session_end").alias("_s_end"),
        F.col("is_finalized").alias("_s_finalized"),
        F.col("is_censored").alias("_s_censored"),
    )
    # Lấy khoảng thời gian dữ liệu đã nạp đầy đủ của từng nguồn
    prog = progress.select(
        "source_id",
        F.col("coverage_start").alias("_cov_start"),
        F.col("complete_through").alias("_cov_end"),
    )
    # LEFT JOIN để giữ toàn bộ dòng feature (kể cả phiên mở/thiếu metadata vẫn giữ để inference)
    return (
        features
        .join(sess, on=["session_key", "source_id"], how="left")
        .join(prog, on="source_id", how="left")
    )


def _find_future_purchases(joined: DataFrame, events: DataFrame) -> DataFrame:
    """Bước 2: Tìm các phiên có ít nhất 1 sự kiện purchase trong cửa sổ tương lai (observation_time, session_end]."""
    # Lọc toàn bộ sự kiện purchase hợp lệ từ silver.fact_events
    purchases = (
        events
        .filter(~F.coalesce(F.col("session_missing"), F.lit(False)))
        .filter(F.col("user_session").isNotNull() & (F.trim(F.col("user_session")) != ""))
        .filter(F.col("event_type") == "purchase")
        .withColumn("session_key", _make_session_key())
        .select(
            F.col("session_key").alias("_p_session_key"),
            F.col("source_id").alias("_p_source_id"),
            F.col("event_time").alias("_p_time"),
        )
    )

    # Khớp purchase cùng phiên, cùng nguồn, xảy ra NGHIÊM NGẶT SAU cutoff (> observation_time) và trong phiên (<= session_end)
    return (
        joined.select("session_key", "source_id", "observation_time", "_s_end")
        .join(
            purchases,
            (F.col("session_key") == F.col("_p_session_key"))
            & (F.col("source_id") == F.col("_p_source_id"))
            & (F.col("_p_time") > F.col("observation_time"))
            & (F.col("_p_time") <= F.col("_s_end")),
            how="inner",
        )
        .select("session_key", "source_id")
        .distinct()  # 1 phiên mua nhiều món vẫn chỉ đánh dấu 1 lần (nhãn nhị phân 0/1)
        .withColumn("_has_future_purchase", F.lit(True))
    )


def _can_label_condition() -> F.Column:
    """Bước 3: Điều kiện fail-closed — chỉ gán nhãn 0/1 khi phiên đã chốt và đủ biên coverage ±30 phút."""
    # Phiên phải cách 2 đầu biên dữ liệu ít nhất 30 phút để chắc chắn không bị cắt dở
    coverage_ok = (
        F.col("_cov_start").isNotNull()
        & F.col("_cov_end").isNotNull()
        & F.col("_s_start").isNotNull()
        & F.col("_s_end").isNotNull()
        & (F.unix_timestamp("_s_start") >= F.unix_timestamp("_cov_start") + CLOSURE_SECONDS)
        & (F.unix_timestamp("_s_end") + CLOSURE_SECONDS <= F.unix_timestamp("_cov_end"))
    )
    # Phải đồng thời: đủ coverage + TV3 xác nhận finalized + chưa bị đánh dấu censored
    return (
        coverage_ok
        & F.coalesce(F.col("_s_finalized"), F.lit(False))
        & (~F.coalesce(F.col("_s_censored"), F.lit(True)))
    )


def attach_labels(
    features: DataFrame,
    events: DataFrame,
    sessions: DataFrame,
    progress: DataFrame,
) -> DataFrame:
    """Hàm chính ML05: gắn label (1/0/NULL) cùng metadata phiên vào bảng feature."""
    joined = _join_session_and_coverage(features, sessions, progress)
    future_hits = _find_future_purchases(joined, events)
    can_label = _can_label_condition()

    return (
        joined
        .join(future_hits, on=["session_key", "source_id"], how="left")
        # Chuẩn hóa kiểu cột metadata phiên đầu ra
        .withColumn("session_start", F.col("_s_start").cast("timestamp"))
        .withColumn("session_end", F.col("_s_end").cast("timestamp"))
        .withColumn("is_finalized", F.coalesce(F.col("_s_finalized"), F.lit(False)).cast("boolean"))
        # Nếu thiếu coverage hoặc chưa finalized -> ép is_censored = True (fail-closed)
        .withColumn("is_censored", F.when(can_label, F.lit(False)).otherwise(F.lit(True)).cast("boolean"))
        # Gán nhãn: đủ điều kiện -> 1 (có mua sau cutoff) / 0 (không mua); thiếu điều kiện -> NULL (không đưa vào train/eval)
        .withColumn(
            "label",
            F.when(
                can_label,
                F.when(F.coalesce(F.col("_has_future_purchase"), F.lit(False)), F.lit(1)).otherwise(F.lit(0)),
            ).otherwise(F.lit(None)).cast("int"),
        )
        # Xóa các cột tạm nội bộ trước khi trả về
        .drop("_s_start", "_s_end", "_s_finalized", "_s_censored", "_cov_start", "_cov_end", "_has_future_purchase")
    )


if __name__ == "__main__":
    # Theo quy tắc repo: CLI ghi Delta sẽ mở ở ML11, không chạy giả thành công
    raise NotImplementedError("CLI ghi Delta sẽ triển khai ở ML11.")