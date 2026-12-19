"""Tạo bộ 20 đặc trưng bằng PySpark DataFrame từ silver.fact_events (chống leakage)."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F 

# Thứ tự chuẩn 20 cột feature dùng cho VectorAssembler ở bước ML07
FEATURE_COLUMNS = [
    # 1. Lịch sử user trước phiên hiện tại (8 cột)
    "user_past_purchases", "user_past_conv_rate",
    "user_smoothed_conversion_rate", "user_past_events",
    "user_past_sessions", "user_sessions_30d",
    "hours_since_last_session", "is_returning_user",
    # 2. Hành vi trong phiên trước cutoff (6 cột)
    "view_ratio", "cart_count", "remove_count",
    "cart_to_view_ratio", "last_is_cart", "unique_products",
    # 3. Sản phẩm & giá trị giỏ hàng (3 cột)
    "cart_event_value_proxy", "cutoff_mean_price", "max_popularity",
    # 4. Thời gian & nhịp độ tương tác (3 cột)
    "product_dwell_time", "elapsed_seconds", "start_hour",
]

THIRTY_DAYS_SEC = 30 * 86400  # 30 ngày tính bằng giây (dùng cho user_sessions_30d)

def _make_session_key() -> F.Column:
    """Băm SHA-256 mảng JSON [source_id, user_id, user_session] thuần JVM.
    Khớp 100% common.identity.session_key và tách riêng namespace giữa 2 nguồn (T07).
    """
    return F.sha2(
        F.to_json(F.array(
            F.col("source_id"),
            F.col("user_id").cast("bigint").cast("string"),
            F.trim(F.col("user_session")),
        )),
        256,
    )


def _prepare_events(events: DataFrame) -> DataFrame:
    """Bước 1: Lọc sự kiện hợp lệ, chuẩn hóa giá hợp lệ và đánh số thứ tự rn trong phiên."""
    valid = (
        events
        # Bỏ event thiếu session (tận dụng cờ session_missing đã clean từ TV2)
        .filter(~F.coalesce(F.col("session_missing"), F.lit(False)))
        .filter(F.col("user_session").isNotNull() & (F.trim(F.col("user_session")) != ""))
        # Gắn khóa phiên chuẩn namespace
        .withColumn("session_key", _make_session_key())
        # Chỉ giữ giá hợp lệ (tận dụng cờ price_valid từ TV2); giá lỗi thành NULL để avg() tự bỏ qua
        .withColumn(
            "valid_price",
            F.when(
                F.coalesce(F.col("price_valid"), F.lit(False)) & F.col("price").isNotNull(),
                F.col("price").cast("double"),
            ),
        )
    )
    # Đánh số sự kiện 1, 2, 3... theo thời gian trong từng phiên (event_id giữ thứ tự ổn định)
    w_sess = Window.partitionBy("session_key").orderBy("event_time", "event_id")
    return valid.withColumn("rn", F.row_number().over(w_sess))

def _summarize_sessions(ranked: DataFrame, cutoff_events: int) -> tuple[DataFrame, DataFrame]:
    """Bước 2: Tổng hợp thông tin cấp phiên và lọc các phiên đủ điều kiện dự đoán tại mốc T."""
    sess_all = ranked.groupBy("source_id", "user_key", "session_key").agg(
        F.count("*").alias("event_count"),
        F.min("event_time").alias("session_start"),
        F.max("event_time").alias("session_end"),
        # Thời điểm cutoff (sự kiện thứ T) và sự kiện ngay sau đó (thứ T+1) để kiểm tra tie
        F.max(F.when(F.col("rn") == cutoff_events, F.col("event_time"))).alias("observation_time"),
        F.max(F.when(F.col("rn") == cutoff_events + 1, F.col("event_time"))).alias("t_next"),
        # Kiểm tra đã có purchase trong prefix (rn <= T) chưa
        F.max(F.when((F.col("rn") <= cutoff_events) & (F.col("event_type") == "purchase"), 1).otherwise(0)).alias("purchased_in_prefix"),
        # Cờ phiên có mua (chỉ dùng cho các phiên QUÁ KHỨ khi tính lịch sử user ở bước sau)
        F.max(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("session_has_purchase"),
    )
    # Lọc phiên đủ điều kiện (eligible):
    # 1) Đủ ít nhất T sự kiện
    # 2) Không bị hòa timestamp (tie) ngay ranh giới giữa sự kiện T và T+1
    # 3) Chưa mua hàng trong T sự kiện đầu tiên
    eligible = (
        sess_all
        .filter(
            (F.col("event_count") >= cutoff_events)
            & ~((F.col("event_count") > cutoff_events) & (F.col("t_next") == F.col("observation_time")))
            & (F.col("purchased_in_prefix") == 0)
        )
        .select("source_id", "user_key", "session_key", "session_start", "observation_time")
    )
    return sess_all, eligible
def _compute_user_history(eligible: DataFrame, sess_all: DataFrame) -> DataFrame:
    """Bước 3 (Nhóm 1 — 8 feature): Tính lịch sử user nhân quả chặt (prev.session_end < curr.session_start)."""
    curr = eligible.alias("c")
    prev = sess_all.select(
        F.col("source_id").alias("p_source_id"),
        F.col("user_key").alias("p_user_key"),
        F.col("session_key").alias("p_session_key"),
        F.col("session_end").alias("p_session_end"),
        F.col("event_count").alias("p_event_count"),
        F.col("session_has_purchase").alias("p_has_purchase"),
    ).alias("p")
    # Điều kiện phiên quá khứ nằm trong cửa sổ 30 ngày trước phiên hiện tại
    in_30d = (
        F.col("p.p_session_end").isNotNull()
        & ((F.unix_timestamp("c.session_start") - F.unix_timestamp("p.p_session_end")) <= THIRTY_DAYS_SEC)
    )
    return (
        # LEFT JOIN để giữ cả khách mới (không có phiên trước -> user_past_sessions = 0)
        curr.join(
            prev,
            (F.col("c.source_id") == F.col("p.p_source_id"))
            & (F.col("c.user_key") == F.col("p.p_user_key"))
            & (F.col("p.p_session_end") < F.col("c.session_start")),  # Chặn leakage: chỉ lấy phiên đã kết thúc
            how="left",
        )
        .groupBy("c.session_key", "c.source_id", "c.user_key", "c.session_start", "c.observation_time")
        .agg(
            F.count("p.p_session_key").cast("double").alias("user_past_sessions"),
            F.coalesce(F.sum("p.p_has_purchase"), F.lit(0)).cast("double").alias("user_past_purchases"),
            F.coalesce(F.sum("p.p_event_count"), F.lit(0)).cast("double").alias("user_past_events"),
            F.coalesce(F.sum(F.when(in_30d, 1).otherwise(0)), F.lit(0)).cast("double").alias("user_sessions_30d"),
            F.max("p.p_session_end").alias("_last_prev_end"),
        )
        # Tỷ lệ chuyển đổi quá khứ (khách mới = 0.0)
        .withColumn(
            "user_past_conv_rate",
            F.when(F.col("user_past_sessions") > 0, F.col("user_past_purchases") / F.col("user_past_sessions"))
            .otherwise(F.lit(0.0)),
        )
        # Tỷ lệ chuyển đổi làm mượt Laplace: (purchases + 1) / (sessions + 2) để giảm nhiễu user ít phiên
        .withColumn(
            "user_smoothed_conversion_rate",
            (F.col("user_past_purchases") + F.lit(1.0)) / (F.col("user_past_sessions") + F.lit(2.0)),
        )
        # Số giờ kể từ lần truy cập gần nhất (NULL nếu là khách mới)
        .withColumn(
            "hours_since_last_session",
            F.when(
                F.col("_last_prev_end").isNotNull(),
                (F.unix_timestamp("session_start") - F.unix_timestamp("_last_prev_end")) / F.lit(3600.0),
            ),
        )
        # Cờ khách quay lại (1) hay khách mới (0)
        .withColumn("is_returning_user", F.when(F.col("user_past_sessions") > 0, F.lit(1)).otherwise(F.lit(0)))
        .drop("_last_prev_end", "session_start")
    )
def _compute_causal_popularity(ranked: DataFrame, prefix: DataFrame) -> DataFrame:
    """Bước 4: Tính độ phổ biến sản phẩm nhân quả theo ngày (chỉ cộng các ngày < cutoff_day)."""
    # Đếm số lượt tương tác của mỗi sản phẩm theo từng ngày
    daily_pop = (
        ranked
        .withColumn("event_day", F.to_date("event_time"))
        .groupBy("source_id", "product_key", "event_day")
        .agg(F.count("*").cast("double").alias("day_cnt"))
    )
    # Chỉ tra cứu cho các cặp (sản phẩm, ngày cutoff) thực sự xuất hiện trong prefix
    needed = prefix.select("source_id", "product_key", "cutoff_day").distinct()
    return (
        needed.alias("n")
        .join(
            daily_pop.alias("d"),
            (F.col("n.source_id") == F.col("d.source_id"))
            & (F.col("n.product_key") == F.col("d.product_key"))
            & (F.col("d.event_day") < F.col("n.cutoff_day")),  # Chặn leakage: không nhìn ngày hôm nay/tương lai
            how="left",
        )
        .groupBy("n.source_id", "n.product_key", "n.cutoff_day")
        .agg(F.coalesce(F.sum("d.day_cnt"), F.lit(0.0)).alias("prod_popularity"))
    )
def _compute_dwell_time(prefix: DataFrame) -> DataFrame:
    """Bước 5: Tính product_dwell_time (thời gian dừng xem trung bình có trọng số theo lượt view)."""
    w_int = Window.partitionBy("session_key").orderBy("event_time")
    return (
        prefix
        # Gộp theo từng mốc giây để xử lý các sự kiện trùng timestamp
        .groupBy("session_key", "event_time")
        .agg(F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast("double").alias("n_views"))
        # Tính khoảng thời gian (_gap) từ mốc hiện tại đến mốc kế tiếp trong prefix
        .withColumn("_next_time", F.lead("event_time", 1).over(w_int))
        .withColumn("_gap", (F.unix_timestamp("_next_time") - F.unix_timestamp("event_time")).cast("double"))
        # Chỉ tính trên các mốc có hành động view và có sự kiện tiếp theo
        .filter(F.col("_gap").isNotNull() & (F.col("n_views") > 0))
        .groupBy("session_key")
        .agg((F.sum(F.col("_gap") * F.col("n_views")) / F.sum("n_views")).cast("double").alias("product_dwell_time"))
    )
def _compute_prefix_features(
    prefix: DataFrame,
    causal_pop: DataFrame,
    dwell_df: DataFrame,
    cutoff_events: int,
) -> DataFrame:
    """Bước 6 (Nhóm 2, 3, 4 — 12 feature): Tổng hợp đặc trưng CHỈ từ prefix (rn <= T)."""
    return (
        prefix
        .join(causal_pop, on=["source_id", "product_key", "cutoff_day"], how="left")
        .groupBy("session_key")
        .agg(
            # Nhóm 2: Hành vi trong phiên
            (F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)) / F.count("*")).cast("double").alias("view_ratio"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast("double").alias("_view_cnt"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).cast("double").alias("cart_count"),
            F.sum(F.when(F.col("event_type") == "remove_from_cart", 1).otherwise(0)).cast("double").alias("remove_count"),
            F.max(F.when((F.col("rn") == cutoff_events) & (F.col("event_type") == "cart"), 1).otherwise(0)).alias("last_is_cart"),
            F.countDistinct("product_key").cast("double").alias("unique_products"),
            # Nhóm 3: Sản phẩm & giá trị giỏ hàng
            F.coalesce(F.sum(F.when(F.col("event_type") == "cart", F.col("valid_price"))), F.lit(0.0)).alias("cart_event_value_proxy"),
            F.avg(F.when(F.col("event_time") == F.col("observation_time"), F.col("valid_price"))).cast("double").alias("cutoff_mean_price"),
            F.coalesce(F.max("prod_popularity"), F.lit(0.0)).cast("double").alias("max_popularity"),
            # Nhóm 4: Thời gian
            (F.unix_timestamp(F.max("event_time")) - F.unix_timestamp(F.min("event_time"))).cast("double").alias("elapsed_seconds"),
            F.hour(F.min("event_time")).cast("int").alias("start_hour"),
        )
        # Cộng 1 ở mẫu để tránh chia cho 0 khi phiên chưa có sự kiện view nào
        .withColumn("cart_to_view_ratio", F.col("cart_count") / (F.col("_view_cnt") + F.lit(1.0)))
        .drop("_view_cnt")
        # Nối product_dwell_time (LEFT JOIN: phiên không có khoảng view hợp lệ giữ NULL)
        .join(dwell_df, on="session_key", how="left")
    )
def build_features(events: DataFrame, cutoff_events: int = 5) -> DataFrame:
    """Hàm chính điều phối pipeline tạo 20 đặc trưng từ silver.fact_events tại mốc T."""
    ranked = _prepare_events(events)
    sess_all, eligible = _summarize_sessions(ranked, cutoff_events)
    # Cắt cứng prefix rn <= cutoff_events — bịt kín hoàn toàn dữ liệu tương lai từ bước T+1 trở đi
    prefix = (
        ranked
        .filter(F.col("rn") <= cutoff_events)
        .join(eligible.select("session_key", "observation_time"), on="session_key", how="inner")
        .withColumn("cutoff_day", F.to_date("observation_time"))
    )
    user_hist = _compute_user_history(eligible, sess_all)
    causal_pop = _compute_causal_popularity(ranked, prefix)
    dwell_df = _compute_dwell_time(prefix)
    prefix_feats = _compute_prefix_features(prefix, causal_pop, dwell_df, cutoff_events)
    # Ghép nhánh lịch sử user (8 cột) + nhánh prefix (12 cột) thành bảng 20 đặc trưng hoàn chỉnh
    return (
        user_hist
        .join(prefix_feats, on="session_key", how="inner")
        .select("session_key", "source_id", "user_key", "observation_time", *FEATURE_COLUMNS)
    )