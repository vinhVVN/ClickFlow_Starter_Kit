"""Kế hoạch thực thi ML11 trên một snapshot Silver ổn định, đúng một T."""

from contextlib import ExitStack, contextmanager
from functools import partial
import json
from time import monotonic

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, TimestampType

from machine_learning.config import OBSERVATION_WINDOWS, SOURCE_ID
from machine_learning.features import _reject, _schema, build_features
from machine_learning.labels import labels_from_outcomes, session_outcomes, validate_label_inputs
from machine_learning.popularity import popularity_from_views, view_rows
from machine_learning.prefix import prefixes_from_mapped
from machine_learning.session_adapter import derive_event_keys
from machine_learning.session_split import assign_session_split


@contextmanager
def ml11_stage(name):
    """Log cả action Spark, không coi dựng lazy plan là hoàn tất bước."""
    started = monotonic()
    metrics = {}
    print(f"ML11_STAGE {name} START", flush=True)
    try:
        yield metrics
    except Exception as exc:
        print("ML11_STAGE " + name + " FAILED " + json.dumps({
            "seconds": round(monotonic() - started, 3), "error_type": type(exc).__name__,
        }), flush=True)
        raise
    else:
        metrics["seconds"] = round(monotonic() - started, 3)
        print("ML11_STAGE " + name + " DONE " + json.dumps(metrics, sort_keys=True), flush=True)


def _cache(stack, frame, storage_level=StorageLevel.DISK_ONLY):
    # Chỉ thu hồi cache do chính lần chạy này tạo, kể cả khi validation lỗi.
    if not frame.is_cached:
        frame.persist(storage_level)
        stack.callback(frame.unpersist, blocking=True)
    return frame


def _mapped_events(events, sessions, cache):
    """event_id và session_key đã kiểm tra duy nhất trước phép nối nhiều-một."""
    _schema(events, "events", {
        "event_time": TimestampType, "event_type": StringType,
        "product_id": (LongType, StringType), "category_id": (LongType, StringType),
    })
    keyed = derive_event_keys(events)
    _reject(events, F.col("event_time").isNull() | F.col("event_type").isNull(),
            "events: thiếu event_time/event_type")
    _reject(sessions, F.col("session_start").isNull(), "sessions: thiếu session_start")
    mapped = cache(keyed.select(
        "event_id", "session_key", "source_id", "event_type", "event_time",
        "product_id", "category_id",
    ).join(sessions.select(
        "session_key", F.col("source_id").alias("_session_source"), "session_start", "session_end",
    ), "session_key", "left"))
    # Một action vừa đếm vừa kiểm tra toàn bộ mapping, bao gồm nguồn ngoài Cosmetics.
    stats = mapped.agg(
        F.count("*").alias("rows"),
        F.count_if(~F.col("source_id").eqNullSafe(F.col("_session_source"))).alias("bad_link"),
        F.count_if((F.col("event_time") < F.col("session_start"))
                   | (F.col("event_time") > F.col("session_end"))).alias("bad_time"),
    ).first()
    if stats.bad_link:
        raise ValueError("event_sessions: tham chiếu không tồn tại hoặc khác nguồn")
    if stats.bad_time:
        raise ValueError("event_sessions: event nằm ngoài thời gian phiên")
    return mapped.drop("_session_source", "session_end"), stats.rows


def _prepare_prefix(events, sessions, split, observation_t, cache, retain):
    """Giữ prefix và popularity đến f14, giữ outcomes đến bước gắn nhãn."""
    summary = {}
    with ExitStack() as mapping:
        with ml11_stage("mapping") as metrics:
            mapped, summary["mapped_event_count"] = _mapped_events(
                events, sessions, partial(_cache, mapping))
            summary["event_count"] = events.count()
            totals = sessions.agg(
                F.count("*").alias("total"),
                F.count_if(F.col("source_id") == SOURCE_ID).alias("target"),
            ).first()
            summary["session_count"] = totals.total
            metrics.update(summary)
        # View thiếu session vẫn vào lịch sử. Chỉ mapping quyết định ngày tra cứu.
        with ml11_stage("popularity") as metrics:
            popularity = cache(popularity_from_views(
                view_rows(events), view_rows(mapped, "session_start")))
            summary["popularity_count"] = popularity.count()
            metrics["rows"] = summary["popularity_count"]

        with ml11_stage("outcomes") as metrics:
            outcomes = retain(session_outcomes(mapped))
            # Một dòng thống kê, không thu danh sách session/event về driver.
            skew = outcomes.agg(
                F.count("*").alias("rows"),
                F.max("_label_actual_count").alias("max_session_events"),
                F.percentile_approx("_label_actual_count", [0.5, 0.95, 0.99], 1000)
                .alias("session_events_p50_p95_p99"),
            ).first().asDict()
            summary["session_size_stats"] = skew
            metrics.update(skew)
        purchases = outcomes.select(
            "session_key", F.col("_label_first_purchase").alias("_first_purchase"))
        with ml11_stage("prefix") as metrics:
            prefix, observations, audit = prefixes_from_mapped(
                mapped.filter(F.col("source_id") == SOURCE_ID).drop("session_start"),
                split.filter(F.col("source_id") == SOURCE_ID),
                purchases, (observation_t,), cache=cache)
            counts = {row.status: row["count"] for row in audit.groupBy("status").count().collect()}
            summary.update(audit_by_status=counts, audit_count=sum(counts.values()))
            if summary["audit_count"] != totals.target:
                raise RuntimeError("Audit không phủ đủ phiên của nguồn, dừng trước MERGE")
            prefix = cache(prefix)
            prefix_count = prefix.count()
            if prefix_count != observation_t * counts.get("eligible", 0):
                raise RuntimeError("Số tương tác trong prefix không khớp số phiên eligible × T")
            metrics.update(rows=prefix_count, audit_by_status=counts)
    return prefix, observations, popularity, outcomes, summary


@contextmanager
def ml11_snapshot(events, sessions, progress, observation_t):
    """Dùng chung các phép biến đổi EPP và giới hạn thời gian giữ cache trên executor."""
    if type(observation_t) is not int or observation_t not in OBSERVATION_WINDOWS:
        raise ValueError("T không hợp lệ")
    # EventLoggingListener chạy trong driver. Plan của lineage/cache có thể
    # rất dài dù fixture ít dòng; giới hạn mô tả trước action đầu tiên.
    # Giữ thiết lập đến Gold MERGE trong cùng Spark session, không tắt event log.
    events.sparkSession.conf.set("spark.sql.maxPlanStringLength", "8192")
    sessions = sessions.select("session_key", "source_id", "session_start", "session_end",
                               "event_count", "is_finalized", "is_censored")
    with ExitStack() as output:
        with ExitStack() as labels:
            retain = partial(_cache, labels)
            with ml11_stage("split") as metrics:
                split = _cache(labels, assign_session_split(sessions, progress),
                               StorageLevel.MEMORY_AND_DISK)
                metrics["rows"] = split.count()
            with ExitStack() as inputs:
                cache = partial(_cache, inputs)
                prefix, observations, popularity, outcomes, summary = _prepare_prefix(
                    events, sessions, split, observation_t, cache, retain)
                with ml11_stage("f14") as metrics:
                    features = retain(build_features(prefix, observations, popularity))
                    # Chưa đo kích thước f14: lưu đĩa và materialize toàn bộ
                    # trước khi nhả prefix, tránh giữ heap dựa trên phỏng đoán.
                    metrics["rows"] = features.count()
                    validate_label_inputs(features, sessions)
            with ml11_stage("labels") as metrics:
                labeled = _cache(output, labels_from_outcomes(features, split, outcomes, cache=retain))
                summary["feature_count"] = labeled.count()
                if summary["feature_count"] != summary["audit_by_status"].get("eligible", 0):
                    raise RuntimeError("Số feature không khớp số phiên eligible, dừng trước MERGE")
                metrics["rows"] = summary["feature_count"]
        yield labeled, summary
