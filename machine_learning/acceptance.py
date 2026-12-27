"""ML16 read-only acceptance helpers; all comparisons stay distributed."""

import math
from functools import reduce

from pyspark.sql import functions as F

from machine_learning.config import INTERACTION_TYPES, SOURCE_ID
from machine_learning.labels import attach_purchase_labels
from machine_learning.session_adapter import build_event_sessions
from machine_learning.session_split import assign_session_split
from machine_learning.validation import validate_no_purchase_leakage


def assert_same_rows(left, right, columns, message):
    """Compare multisets, not just counts (also detects duplicate/missing keys)."""
    a, b = left.select(*columns), right.select(*columns)
    if a.exceptAll(b).limit(1).count() or b.exceptAll(a).limit(1).count():
        raise ValueError(message)


def audit_temporal_labels(features, events, sessions, progress, observation_t=5):
    """Recheck prefix cardinality, session boundaries/coverage and future labels."""
    events = events.filter(F.col("source_id") == SOURCE_ID)
    sessions = sessions.filter(F.col("source_id") == SOURCE_ID)
    progress = progress.filter(F.col("source_id") == SOURCE_ID)
    links = build_event_sessions(events, sessions)
    validate_no_purchase_leakage(features, events, links)
    mapped = links.join(events.select("event_id", "event_time", "event_type"), "event_id")
    prefix = (features.select("feature_id", "session_key", "observation_time")
              .join(mapped, "session_key")
              .filter(F.col("event_type").isin(*INTERACTION_TYPES)
                      & (F.col("event_time") <= F.col("observation_time"))))
    counts = prefix.groupBy("feature_id").agg(
        F.count("*").alias("n"), F.max("event_time").alias("cutoff"))
    checked = features.join(counts, "feature_id", "left")
    if checked.filter(F.col("n").isNull() | (F.col("n") != observation_t)
                      | ~F.col("cutoff").eqNullSafe(F.col("observation_time"))).limit(1).count():
        raise ValueError("prefix cardinality/cutoff/tie không hợp lệ")
    split = assign_session_split(sessions, progress).select(
        "session_key", F.col("split").alias("expected_split"))
    if features.join(split, "session_key", "left").filter(
            ~F.col("split").eqNullSafe(F.col("expected_split"))).limit(1).count():
        raise ValueError("split/coverage/finalization không khớp Silver")
    relabeled = attach_purchase_labels(features, events, sessions, progress, links)
    assert_same_rows(features, relabeled, ["feature_id", "label", "label_exclusion_reason"],
                     "label hoặc exclusion reason không khớp Silver")
    return {"rows": features.count(), "prefix_t": observation_t,
            "coverage": [r.asDict() for r in progress.collect()]}


def compare_metrics(actual, expected, tolerance=1e-6):
    """Preserve undefined metrics; never convert NULL to zero."""
    mapping = {"row_count": "eligible_count", "positive_count": "positive_count",
               **{k: k for k in ("threshold", "precision", "recall", "f1", "pr_auc", "roc_auc")}}
    errors = []
    for key, stored_key in mapping.items():
        a, b = actual[key], expected[stored_key]
        if a is None or b is None:
            ok = a is None and b is None
        elif key in ("row_count", "positive_count"):
            ok = a == b
        else:
            ok = math.isfinite(a) and math.isfinite(b) and abs(a - b) <= tolerance
        if not ok:
            errors.append(stored_key)
    if errors:
        raise ValueError("metrics không khớp: " + ", ".join(errors))


def sql_confusion(scored, threshold):
    """Independent Spark SQL reconciliation on labeled observations only."""
    if not math.isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError("threshold không hợp lệ")
    scored.createOrReplaceTempView("_ml16_labeled_scores")
    row = scored.sparkSession.sql(f"""
        SELECT COUNT(*) AS eligible_count,
          SUM(CASE WHEN label=1 THEN 1 ELSE 0 END) AS positive_count,
          SUM(CASE WHEN label=1 AND probability_positive>={threshold!r} THEN 1 ELSE 0 END) AS tp,
          SUM(CASE WHEN label=0 AND probability_positive>={threshold!r} THEN 1 ELSE 0 END) AS fp,
          SUM(CASE WHEN label=0 AND probability_positive<{threshold!r} THEN 1 ELSE 0 END) AS tn,
          SUM(CASE WHEN label=1 AND probability_positive<{threshold!r} THEN 1 ELSE 0 END) AS fn
        FROM _ml16_labeled_scores WHERE label IS NOT NULL
    """).first().asDict()
    tp, fp, fn = (row[k] or 0 for k in ("tp", "fp", "fn"))
    p = tp / (tp + fp) if tp + fp else None
    r = tp / (tp + fn) if tp + fn else None
    row.update(precision=p, recall=r, f1=2*p*r/(p+r) if p is not None and r is not None and p+r else None)
    return row
