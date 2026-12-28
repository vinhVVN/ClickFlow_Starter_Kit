"""ML11 entrypoint: đọc Silver và dựng EPP v4, chưa ghi Delta Gold.

Job này là ranh giới giữa dữ liệu TV3 đã bàn giao và các hàm EPP đã kiểm thử.
Bước ghi `gold.purchase_features` nằm ở writer riêng sau khi schema Gold được
leader duyệt.
"""

from __future__ import annotations

import json
from typing import Any

from machine_learning.config import OBSERVATION_WINDOWS
from machine_learning.pipeline import EPPResult, build_epp_dataset
from machine_learning.session_adapter import build_event_sessions


REQUIRED_TABLES = ("silver.fact_events", "silver.fact_sessions", "silver.source_progress")


def load_silver(spark, batch_id):
    if not batch_id or any(ch not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-" for ch in batch_id):
        raise ValueError("batch_id phải chỉ gồm A-Z, a-z, 0-9, '_' hoặc '-'")
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Spark session ML11 phải dùng timezone UTC")

    missing = [name for name in REQUIRED_TABLES if not spark.catalog.tableExists(name)]
    if missing:
        raise RuntimeError("Thiếu bảng Silver: " + ", ".join(missing))

    return tuple(spark.table(name) for name in REQUIRED_TABLES)


def run_epp_features(
    spark,
    batch_id: str,
    observation_windows: tuple[int, ...] = OBSERVATION_WINDOWS,
) -> tuple[EPPResult, dict[str, Any]]:
    """Đọc ba bảng Silver và trả EPP result cùng audit nhỏ cho run.

    Hàm không ghi bảng, không tạo session và không dùng CSV. Các DataFrame
    trong `EPPResult` vẫn lazy; audit được action hóa để job không báo thành
    công chỉ vì mới dựng execution plan.
    """
    events, sessions, progress = load_silver(spark, batch_id)
    event_sessions = build_event_sessions(events, sessions)
    result = build_epp_dataset(
        events, sessions, progress, event_sessions,
        observation_windows=observation_windows,
    )

    audit_counts = {
        row["status"]: row["count"]
        for row in result.audit.groupBy("status").count().collect()
    }
    summary = {
        "batch_id": batch_id,
        "event_count": events.count(),
        "session_count": sessions.count(),
        "mapped_event_count": event_sessions.count(),
        "feature_count": result.features.count(),
        "audit_count": sum(audit_counts.values()),
        "audit_by_status": audit_counts,
        "popularity_count": result.popularity.count(),
    }
    print("EPP_ML11_FEATURE_BUILD " + json.dumps(summary, sort_keys=True), flush=True)
    return result, summary


def main() -> int:
    from common.config_loader import cli_args, load_config
    from common.spark_session import get_spark

    args = cli_args("Build EPP v4 features from Silver tables")
    config = load_config(args.config)
    spark = get_spark(config, "clickflow-ml11-epp-features")
    try:
        run_epp_features(spark, args.batch_id)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
