"""Cấu hình dùng chung cho luồng EPP từ notebook epp_cosmetics."""

SOURCE_ID = "cosmetics"

# T đếm tương tác view/cart/remove_from_cart, không chỉ đếm view.
OBSERVATION_WINDOWS = tuple(range(2, 9))

INTERACTION_TYPES = (
    "view",
    "cart",
    "remove_from_cart",
)

# Thứ tự này được giữ khi tạo vector và lưu metadata model.
FEATURE_COLUMNS = (
    "view_count",
    "unique_viewed_product_count",
    "observed_duration_minutes",
    "view_rate_per_minute",
    "max_product_popularity",
    "min_product_popularity",
    "mean_observed_view_dwell_minutes",
    "unique_viewed_category_count",
    "session_start_hour_utc",
    "session_start_day_of_week",
    "is_weekend",
    "session_start_day_of_year",
    "cart_event_count",
    "remove_from_cart_event_count",
)

TIMEZONE = "UTC"
# Kiểm tra đóng nhãn; không dùng để chia lại session.
LABEL_CLOSURE_MINUTES = 30

# Khoảng thời gian dạng [start, end).
SPLIT_WINDOWS = (
    ("train", "2019-10-01T00:00:00Z", "2020-01-01T00:00:00Z"),
    ("validation", "2020-01-01T00:00:00Z", "2020-02-01T00:00:00Z"),
    ("test", "2020-02-01T00:00:00Z", "2020-03-01T00:00:00Z"),
)

RANDOM_SEED = 42
